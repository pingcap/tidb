// Copyright 2015 PingCAP, Inc.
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func testCreateTable(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo, tblInfo *model.TableInfo) *model.Job {
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableID:    tblInfo.ID,
		TableName:  tblInfo.Name.L,
		Type:       model.ActionCreateTable,
		BinlogInfo: &model.HistoryInfo{},
	}
	args := &model.CreateTableArgs{TableInfo: tblInfo}
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.NoError(t, err)

	tblInfo.State = model.StatePublic
	checkJobWithHistory(t, ctx, job.ID, nil, tblInfo)
	tblInfo.State = model.StateNone
	return job
}

func testCheckTableState(t *testing.T, store kv.Storage, dbInfo *model.DBInfo, tblInfo *model.TableInfo, state model.SchemaState) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		info, err := m.GetTable(dbInfo.ID, tblInfo.ID)
		require.NoError(t, err)

		if state == model.StateNone {
			require.NoError(t, err)
			return nil
		}

		require.Equal(t, info.Name, tblInfo.Name)
		require.Equal(t, info.State, state)
		return nil
	}))
}

// testTableInfo creates a test table with num int columns and with no index.
func testTableInfo(store kv.Storage, name string, num int) (*model.TableInfo, error) {
	tblInfo := &model.TableInfo{
		Name: ast.NewCIStr(name),
	}
	genIDs, err := genGlobalIDs(store, 1)

	if err != nil {
		return nil, err
	}
	tblInfo.ID = genIDs[0]

	cols := make([]*model.ColumnInfo, num)
	for i := range cols {
		col := &model.ColumnInfo{
			Name:         ast.NewCIStr(fmt.Sprintf("c%d", i+1)),
			Offset:       i,
			DefaultValue: i + 1,
			State:        model.StatePublic,
		}

		col.FieldType = *types.NewFieldType(mysql.TypeLong)
		tblInfo.MaxColumnID++
		col.ID = tblInfo.MaxColumnID
		cols[i] = col
	}
	tblInfo.Columns = cols
	tblInfo.Charset = "utf8"
	tblInfo.Collate = "utf8_bin"
	return tblInfo, nil
}

func genGlobalIDs(store kv.Storage, count int) ([]int64, error) {
	var ret []int64
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	err := kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		var err error
		ret, err = m.GenGlobalIDs(count)
		return err
	})
	return ret, err
}

func testSchemaInfo(store kv.Storage, name string) (*model.DBInfo, error) {
	dbInfo := &model.DBInfo{
		Name: ast.NewCIStr(name),
	}

	genIDs, err := genGlobalIDs(store, 1)
	if err != nil {
		return nil, err
	}
	dbInfo.ID = genIDs[0]
	return dbInfo, nil
}

func testCreateSchema(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo) *model.Job {
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		Type:       model.ActionCreateSchema,
		BinlogInfo: &model.HistoryInfo{},
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{
			Database: dbInfo.Name.L,
			Table:    model.InvolvingAll,
		}},
	}
	ctx.SetValue(sessionctx.QueryString, "skip")
	require.NoError(t, d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, &model.CreateSchemaArgs{DBInfo: dbInfo}, true)))

	dbInfo.State = model.StatePublic
	checkJobWithHistory(t, ctx, job.ID, dbInfo, nil)
	dbInfo.State = model.StateNone
	return job
}

func buildDropSchemaJob(dbInfo *model.DBInfo) *model.Job {
	j := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		Type:       model.ActionDropSchema,
		BinlogInfo: &model.HistoryInfo{},
		InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{
			Database: dbInfo.Name.L,
			Table:    model.InvolvingAll,
		}},
	}
	return j
}

func testDropSchema(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo) *model.Job {
	job := buildDropSchemaJob(dbInfo)
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, &model.DropSchemaArgs{FKCheck: true}, true))
	require.NoError(t, err)
	return job
}

func isDDLJobDone(test *testing.T, t *meta.Mutator, store kv.Storage) bool {
	tk := testkit.NewTestKit(test, store)
	rows := tk.MustQuery("select * from mysql.tidb_ddl_job").Rows()

	if len(rows) == 0 {
		return true
	}
	time.Sleep(testLease)
	return false
}

func testCheckSchemaState(test *testing.T, store kv.Storage, dbInfo *model.DBInfo, state model.SchemaState) {
	isDropped := true

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	for {
		err := kv.RunInNewTxn(ctx, store, false, func(ctx context.Context, txn kv.Transaction) error {
			t := meta.NewMutator(txn)
			info, err := t.GetDatabase(dbInfo.ID)
			require.NoError(test, err)

			if state == model.StateNone {
				isDropped = isDDLJobDone(test, t, store)
				if !isDropped {
					return nil
				}
				require.Nil(test, info)
				return nil
			}

			require.Equal(test, info.Name, dbInfo.Name)
			require.Equal(test, info.State, state)
			return nil
		})
		require.NoError(test, err)

		if isDropped {
			break
		}
	}
}

func TestSchema(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	dbInfo, err := testSchemaInfo(store, "test_schema")
	require.NoError(t, err)

	// create a database.
	tk := testkit.NewTestKit(t, store)
	de := domain.DDLExecutor().(ddl.ExecutorForTest)
	job := testCreateSchema(t, tk.Session(), de, dbInfo)
	testCheckSchemaState(t, store, dbInfo, model.StatePublic)
	testCheckJobDone(t, store, job.ID, true)

	/*** to drop the schema with two tables. ***/
	// create table t with 100 records.
	tblInfo1, err := testTableInfo(store, "t", 3)
	require.NoError(t, err)
	tJob1 := testCreateTable(t, tk.Session(), de, dbInfo, tblInfo1)
	testCheckTableState(t, store, dbInfo, tblInfo1, model.StatePublic)
	testCheckJobDone(t, store, tJob1.ID, true)
	tbl1 := testGetTable(t, domain, tblInfo1.ID)
	txn, err := newTxn(tk.Session())
	require.NoError(t, err)
	for i := 1; i <= 100; i++ {
		_, err := tbl1.AddRecord(tk.Session().GetTableCtx(), txn, types.MakeDatums(i, i, i))
		require.NoError(t, err)
	}
	// create table t1 with 1034 records.
	tblInfo2, err := testTableInfo(store, "t1", 3)
	require.NoError(t, err)
	tk2 := testkit.NewTestKit(t, store)
	tJob2 := testCreateTable(t, tk2.Session(), de, dbInfo, tblInfo2)
	testCheckTableState(t, store, dbInfo, tblInfo2, model.StatePublic)
	testCheckJobDone(t, store, tJob2.ID, true)
	tbl2 := testGetTable(t, domain, tblInfo2.ID)
	txn, err = newTxn(tk.Session())
	require.NoError(t, err)
	for i := 1; i <= 1034; i++ {
		_, err := tbl2.AddRecord(tk2.Session().GetTableCtx(), txn, types.MakeDatums(i, i, i))
		require.NoError(t, err)
	}
	tk3 := testkit.NewTestKit(t, store)
	job = testDropSchema(t, tk3.Session(), de, dbInfo)
	testCheckSchemaState(t, store, dbInfo, model.StateNone)
	ids := make(map[int64]struct{})
	ids[tblInfo1.ID] = struct{}{}
	ids[tblInfo2.ID] = struct{}{}
	checkJobWithHistory(t, tk3.Session(), job.ID, dbInfo, nil)

	// Drop a non-existent database.
	job = &model.Job{
		Version:    model.JobVersion1,
		SchemaID:   dbInfo.ID,
		SchemaName: "test_schema",
		Type:       model.ActionDropSchema,
		BinlogInfo: &model.HistoryInfo{},
	}
	ctx := testkit.NewTestKit(t, store).Session()
	ctx.SetValue(sessionctx.QueryString, "skip")
	err = de.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, &model.DropSchemaArgs{}, true))
	require.True(t, terror.ErrorEqual(err, infoschema.ErrDatabaseDropExists), "err %v", err)

	// Drop a database without a table.
	dbInfo1, err := testSchemaInfo(store, "test1")
	require.NoError(t, err)
	job = testCreateSchema(t, ctx, de, dbInfo1)
	testCheckSchemaState(t, store, dbInfo1, model.StatePublic)
	testCheckJobDone(t, store, job.ID, true)
	job = testDropSchema(t, ctx, de, dbInfo1)
	testCheckSchemaState(t, store, dbInfo1, model.StateNone)
	testCheckJobDone(t, store, job.ID, false)
}

func TestDropSchemaWithManyPartitions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database many_parts")
	tk.MustExec("use many_parts")
	const tableCnt = 2
	for i := range tableCnt {
		tk.MustExec(fmt.Sprintf("create table t%d (a int) partition by hash(a) partitions %d", i, mysql.PartitionCountLimit))
	}

	// Keep the delete ranges so they can be counted below.
	originGC := ddlutil.IsEmulatorGCEnable()
	ddlutil.EmulatorGCDisable()
	originBatchSize := ddl.SetBatchInsertDeleteRangeSize(ddl.DefaultBatchInsertDeleteRangeSize)
	// The schema change event of all the tables together is larger than this limit,
	// so the tables must be split into several events by their size.
	originLimit := kv.TxnEntrySizeLimit.Load()
	kv.TxnEntrySizeLimit.Store(600 * 1024)
	defer func() {
		kv.TxnEntrySizeLimit.Store(originLimit)
		ddl.SetBatchInsertDeleteRangeSize(originBatchSize)
		if originGC {
			ddlutil.EmulatorGCEnable()
		}
	}()

	// Report the first failed step instead of waiting for the statement to return.
	var stepErr atomic.Pointer[terror.Error]
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionDropSchema && job.Error != nil {
			stepErr.CompareAndSwap(nil, job.Error)
		}
	})
	done := make(chan error, 1)
	go func() {
		_, err := tk.Exec("drop database many_parts")
		done <- err
	}()
	for finished := false; !finished; {
		select {
		case err := <-done:
			require.NoError(t, err)
			finished = true
		case <-time.After(10 * time.Millisecond):
			if jobErr := stepErr.Load(); jobErr != nil {
				require.FailNow(t, "drop database step failed", jobErr.Error())
			}
		}
	}
	tk.MustQuery("select count(*) from mysql.gc_delete_range").Check(testkit.Rows(
		strconv.Itoa(tableCnt * (mysql.PartitionCountLimit + 1))))
}

func TestSchemaWaitJob(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	require.True(t, domain.DDL().OwnerManager().IsOwner())

	d2, de2 := ddl.NewDDL(context.Background(),
		ddl.WithEtcdClient(domain.GetEtcdClient()),
		ddl.WithStore(store),
		ddl.WithInfoCache(domain.InfoCache()),
		ddl.WithLease(testLease),
		ddl.WithSchemaLoader(domain),
	)
	det2 := de2.(ddl.ExecutorForTest)
	err := d2.Start(ddl.Normal, pools.NewResourcePool(func() (pools.Resource, error) {
		session := testkit.NewTestKit(t, store).Session()
		session.GetSessionVars().CommonGlobalLoaded = true
		return session, nil
	}, 20, 20, 5))
	require.NoError(t, err)
	defer func() {
		err := d2.Stop()
		require.NoError(t, err)
	}()

	// d2 must not be owner.
	d2.OwnerManager().RetireOwner()
	// wait one-second makes d2 stop pick up jobs.
	time.Sleep(1 * time.Second)

	dbInfo, err := testSchemaInfo(store, "test_schema")
	require.NoError(t, err)
	se := testkit.NewTestKit(t, store).Session()
	testCreateSchema(t, se, det2, dbInfo)
	testCheckSchemaState(t, store, dbInfo, model.StatePublic)

	// d2 must not be owner.
	require.False(t, d2.OwnerManager().IsOwner())

	genIDs, err := genGlobalIDs(store, 1)
	require.NoError(t, err)
	schemaID := genIDs[0]
	doDDLJobErr(t, schemaID, 0, "test_schema", "", model.ActionCreateSchema,
		testkit.NewTestKit(t, store).Session(), det2, store, func(job *model.Job) model.JobArgs {
			return &model.CreateSchemaArgs{DBInfo: dbInfo}
		})
}

func doDDLJobErr(
	t *testing.T,
	schemaID, tableID int64,
	schemaName, tableName string,
	tp model.ActionType,
	ctx sessionctx.Context,
	d ddl.ExecutorForTest,
	store kv.Storage,
	handler func(job *model.Job) model.JobArgs,
) *model.Job {
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   schemaID,
		SchemaName: schemaName,
		TableID:    tableID,
		TableName:  tableName,
		Type:       tp,
		BinlogInfo: &model.HistoryInfo{},
	}
	args := handler(job)
	// TODO: check error detail
	ctx.SetValue(sessionctx.QueryString, "skip")
	require.Error(t, d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true)))
	testCheckJobCancelled(t, store, job, nil)

	return job
}

func testCheckJobCancelled(t *testing.T, store kv.Storage, job *model.Job, state *model.SchemaState) {
	se := testkit.NewTestKit(t, store).Session()
	historyJob, err := ddl.GetHistoryJobByID(se, job.ID)
	require.NoError(t, err)
	require.True(t, historyJob.IsCancelled() || historyJob.IsRollbackDone(), "history job %s", historyJob)
	if state != nil {
		require.Equal(t, historyJob.SchemaState, *state)
	}
}

func TestRenameTableAutoIDs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)
	tk4 := testkit.NewTestKit(t, store)
	dbName := "RenameTableAutoIDs"
	tk1.MustExec(`create schema ` + dbName)
	tk1.MustExec(`create schema ` + dbName + "2")
	tk1.MustExec(`use ` + dbName)
	tk2.MustExec(`use ` + dbName)
	tk3.MustExec(`use ` + dbName)
	tk1.MustExec(`CREATE TABLE t (a int auto_increment primary key nonclustered, b varchar(255), key (b)) AUTO_ID_CACHE 100`)
	tk1.MustExec(`insert into t values (11,11),(2,2),(null,12)`)
	tk1.MustExec(`insert into t values (null,18)`)
	tk1.MustQuery(`select _tidb_rowid, a, b from t`).Sort().Check(testkit.Rows("13 11 11", "14 2 2", "15 12 12", "17 16 18"))

	waitFor := func(col int, tableName, s string) {
		for {
			sql := `admin show ddl jobs where db_name like '` + strings.ToLower(dbName) + `%' and table_name like '` + tableName + `%' and job_type = 'rename table'`
			res := tk4.MustQuery(sql).Rows()
			if len(res) == 1 && res[0][col] == s {
				break
			}

			logutil.DDLLogger().Info("Could not find match", zap.String("tableName", tableName), zap.String("s", s), zap.Int("colNum", col))

			for i := range res {
				strs := make([]string, 0, len(res[i]))
				for j := range res[i] {
					strs = append(strs, res[i][j].(string))
				}
				logutil.DDLLogger().Info("ddl jobs", zap.Strings("jobs", strs))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	alterChan := make(chan error)
	tk2.MustExec(`set @@session.innodb_lock_wait_timeout = 0`)
	tk2.MustExec(`BEGIN`)
	tk2.MustExec(`insert into t values (null, 4)`)

	v1 := dom.InfoSchema().SchemaMetaVersion()

	go func() {
		alterChan <- tk1.ExecToErr(`rename table t to ` + dbName + `2.t2`)
	}()
	waitFor(11, "t", "running")
	waitFor(4, "t", "public")

	// ddl finish does not mean the infoschema loaded.
	// when infoschema v1->v2 switch, it take more time, so we must wait to ensure
	// the new infoschema is used.
	require.Eventually(t, func() bool { return dom.InfoSchema().SchemaMetaVersion() > v1 }, time.Minute, 2*time.Millisecond)

	tk3.MustExec(`BEGIN`)
	tk3.MustExec(`insert into ` + dbName + `2.t2 values (50, 5)`)
	// TODO: still unstable here.
	// This is caused by a known rename table and autoid compatibility issue.
	// In the past we try to fix it by the same auto id allocator before and after table renames.
	//     https://github.com/pingcap/tidb/pull/47892
	// But during infoschema v1->v2 switch, infoschema full load happen, then both the old and new
	// autoid instance exists. tk2 here use the old autoid allocator, cause txn conflict on index key
	// b=20, conflicting with the next line insert values (20, 5)
	tk2.MustExec(`insert into t values (null, 6)`)
	tk3.MustExec(`insert into ` + dbName + `2.t2 values (20, 5)`)
	// Done: Fix https://github.com/pingcap/tidb/issues/46904
	tk2.MustExec(`insert into t values (null, 6)`)
	tk3.MustExec(`insert into ` + dbName + `2.t2 values (null, 7)`)
	tk2.MustExec(`COMMIT`)

	waitFor(11, "t", "done")
	tk2.MustExec(`BEGIN`)
	tk2.MustExec(`insert into ` + dbName + `2.t2 values (null, 8)`)

	tk3.MustExec(`insert into ` + dbName + `2.t2 values (null, 9)`)
	tk2.MustExec(`insert into ` + dbName + `2.t2 values (null, 10)`)
	tk3.MustExec(`COMMIT`)

	waitFor(11, "t", "synced")
	tk2.MustExec(`COMMIT`)
	tk3.MustQuery(`select _tidb_rowid, a, b from ` + dbName + `2.t2`).Sort().Check(testkit.Rows(""+
		"13 11 11",
		"14 2 2",
		"15 12 12",
		"17 16 18",
		"19 18 4",
		"51 50 5",
		"53 52 6",
		"54 20 5",
		"56 55 6",
		"58 57 7",
		"60 59 8",
		"62 61 9",
		"64 63 10",
	))

	require.NoError(t, <-alterChan)
	tk2.MustQuery(`select _tidb_rowid, a, b from ` + dbName + `2.t2`).Sort().Check(testkit.Rows(""+
		"13 11 11",
		"14 2 2",
		"15 12 12",
		"17 16 18",
		"19 18 4",
		"51 50 5",
		"53 52 6",
		"54 20 5",
		"56 55 6",
		"58 57 7",
		"60 59 8",
		"62 61 9",
		"64 63 10",
	))
}

// enableReadOnlyDDLFp enables the failpoint to mock read-only DDLs.
func enableReadOnlyDDLFp(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
}

func TestAlterSchemaReadonlyBasic(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("alter database test read only = 1")
	tk.MustQuery("show create database test").Check(testkit.Rows("test CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
	v := sessiontxn.GetTxnManager(tk.Session()).GetTxnInfoSchema().SchemaMetaVersion()
	tk.MustExec("alter database test read only = 1")
	tk.MustQuery("show create database test").Check(testkit.Rows("test CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
	require.Equal(t, v, sessiontxn.GetTxnManager(tk.Session()).GetTxnInfoSchema().SchemaMetaVersion())
	tk.MustExec("alter database test read only = 0")
	tk.MustQuery("show create database test").Check(testkit.Rows("test CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"))
	// note
	tk.MustExec("alter database test read only = 0")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1105 database test is already in the read-write state"))
	tk.MustExec("alter database test read only = 1")
	tk.MustExec("alter database test read only = 1")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1105 database test is already in the read-only state"))
	tk.MustQuery("select 1 for update").Check(testkit.Rows("1"))
	tk.MustExec("set tidb_enable_shared_lock_promotion = on")
	tk.MustQuery("select 1 for share").Check(testkit.Rows("1"))
	// Can't modify the read-only status when TiDB is in restricted read-only mode.
	tk.MustExec("set global tidb_restricted_read_only = 1")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	tk.MustGetErrMsg("alter database test read only = 1", "[planner:1836]Running in read-only mode")
}

func TestAlterSchemaReadonlyPrivilege(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("create user 'u1'@'%'")
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	defer se.Close()
	require.NoError(t, se.Auth(&auth.UserIdentity{Username: "u1", Hostname: "%"}, nil, nil, nil))
	ctx := context.Background()
	_, err = se.Execute(ctx, "alter database test read only = 1")
	require.Equal(t, "[planner:1044]Access denied for user 'u1'@'%' to database 'test'", err.Error())
	_, err = se.Execute(ctx, "alter database test read only = 0")
	require.Equal(t, "[planner:1044]Access denied for user 'u1'@'%' to database 'test'", err.Error())

	tk.MustExec("grant alter on test.* to 'u1'@'%'")
	_, err = se.Execute(ctx, "alter database test read only = 1")
	require.NoError(t, err)
	_, err = se.Execute(ctx, "alter database test read only = 0")
	require.NoError(t, err)
}

func TestSchemaReadOnlyAffectAllUsers(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("create table if not exists test.t(a int)")
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	defer se.Close()
	userTK := testkit.NewTestKitWithSession(t, store, se)
	tcs := []struct {
		user string
		priv string
	}{
		{"u1", "all"},
		// SUPER does not grant INSERT or the explicit read-only bypass.
		{"u2", "super, insert"},
		{"u3", "insert"},
	}
	tk.MustExec("alter database test read only = 1")
	for _, tc := range tcs {
		tk.MustExec(fmt.Sprintf("create user '%s'@'%%'", tc.user))
		tk.MustExec(fmt.Sprintf("grant %s on *.* to '%s'@'%%'", tc.priv, tc.user))
		require.NoError(t, se.Auth(&auth.UserIdentity{Username: tc.user, Hostname: "%"}, nil, nil, nil))
		userTK.MustGetErrMsg("insert into test.t values (1)", "[schema:3989]Schema 'test' is in read only mode.")
	}
	tk.MustExec("alter database test read only = 0")
	for _, tc := range tcs {
		require.NoError(t, se.Auth(&auth.UserIdentity{Username: tc.user, Hostname: "%"}, nil, nil, nil))
		userTK.MustExec("insert into test.t values (1)")
	}
}

func TestSchemaReadOnlyUsesWriteTargetSchema(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database ro")
	tk.MustExec("create table ro.t(id int primary key, v int)")
	tk.MustExec("create table ro.heap(v int)")
	tk.MustExec("create table ro.clustered(id int primary key clustered, v int)")
	tk.MustExec("create sequence ro.s")
	tk.MustExec("create database rw")
	tk.MustExec("create table rw.a(id int primary key, v int)")
	tk.MustExec("create table rw.t(id int primary key, w int)")
	tk.MustExec("insert into ro.t values (1, 1)")
	tk.MustExec("insert into ro.heap values (1)")
	tk.MustExec("insert into rw.a values (1, 1)")
	tk.MustExec("insert into rw.t values (1, 1)")
	tk.MustExec("alter database ro read only = 1")

	errMsg := "[schema:3989]Schema 'ro' is in read only mode."
	tk.MustGetErrMsg("prepare alter_default_no_db from 'alter database default character set latin1'", "[planner:1046]No database selected")
	// The session has no current database. The write target must be derived from
	// the table source instead of the session's CurrentDB.
	tk.MustGetErrMsg("update ro.t set v = 2 where id = 1", errMsg)
	tk.MustGetErrMsg("update ro.t set t.v = 2 where id = 1", errMsg)
	tk.MustGetErrMsg("delete a from ro.t a", errMsg)
	tk.MustGetErrMsg("batch on id limit 100 update ro.t set v = 2", errMsg)
	tk.MustGetErrMsg("create sequence ro.s2", errMsg)
	tk.MustGetErrMsg("alter sequence ro.s increment by 2", errMsg)
	tk.MustGetErrMsg("drop sequence ro.s", errMsg)
	tk.MustExec("set tidb_opt_write_row_id = 1")
	tk.MustGetErrMsg("update ro.heap set _tidb_rowid = 2", errMsg)
	tk.MustGetErrMsg("update ro.heap set heap._tidb_rowid = 2", errMsg)

	// The write target must still be resolved when qualified tables have the
	// same name or a delete alias conflicts with an unaliased table name.
	tk.MustExec("use rw")
	tk.MustGetErrMsg("update ro.t, rw.t set t.v = 2", errMsg)
	tk.MustGetErrMsg("delete t from ro.t t join rw.t", errMsg)
	tk.MustExec("update ro.t, rw.t set t.w = 2")
	tk.MustExec("delete t from rw.t t join ro.t")
	tk.MustExec("prepare alter_default from 'alter database default character set latin1'")
	// The statement is rebound to CurrentDB on every execution. Executing it
	// once also changes the schema version, so the next execution exercises the
	// schema-changed preprocessing path.
	tk.MustExec("execute alter_default")
	tk.MustQuery("select default_character_set_name from information_schema.schemata where schema_name = 'rw'").Check(testkit.Rows("latin1"))
	// This statement records the new schema version. Only USE runs before its
	// execution, so it covers rebinding when the schema version is unchanged.
	tk.MustExec("prepare alter_default_same_schema from 'alter database default character set latin1'")

	// CurrentDB preserves the spelling used by USE, while schema comparisons
	// are case-insensitive.
	tk.MustExec("use Ro")
	currentDBErrMsg := "[schema:3989]Schema 'Ro' is in read only mode."
	tk.MustGetErrMsg("execute alter_default_same_schema", currentDBErrMsg)
	tk.MustExec("deallocate prepare alter_default_same_schema")
	tk.MustGetErrMsg("update t set v = 2 where id = 1", errMsg)
	tk.MustGetErrMsg("delete t from t", errMsg)
	tk.MustGetErrMsg("delete t from Ro.t", errMsg)
	tk.MustGetErrMsg("execute alter_default", currentDBErrMsg)
	tk.MustExec("deallocate prepare alter_default")
	tk.MustGetErrMsg("alter database default character set latin1", currentDBErrMsg)
	tk.MustGetErrMsg("alter schema default collate latin1_bin", currentDBErrMsg)
	tk.MustQuery("select default_character_set_name from information_schema.schemata where schema_name = 'ro'").Check(testkit.Rows("utf8mb4"))
	tk.MustGetErrMsg("create sequence s2", currentDBErrMsg)
	tk.MustGetErrMsg("alter sequence s increment by 2", currentDBErrMsg)
	tk.MustGetErrMsg("drop sequence s", currentDBErrMsg)
	// Changing READ ONLY itself must stay allowed so the database can be made writable.
	tk.MustExec("alter database read only = 0")
	tk.MustExec("alter database read only = 1")

	// Invalid assignments and delete targets must retain their planner errors
	// instead of being rejected based on the read-only current database.
	tk.MustGetErrCode("update rw.t set missing = 1", errno.ErrBadField)
	tk.MustGetErrCode("update ro.clustered set _tidb_rowid = 2", errno.ErrBadField)
	tk.MustGetErrCode("delete missing from ro.t", errno.ErrUnknownTable)

	// An unqualified assignment that can target both schemas must fail closed.
	tk.MustGetErrMsg("update ro.t, rw.a set v = 2", errMsg)

	// The current database and read sources do not make a writable target read-only.
	tk.MustExec("update rw.a set v = 2 where id = 1")
	tk.MustGetErrMsg("update ro.t set v = 2 where id = 1", errMsg)
	tk.MustGetErrMsg("update rw.a join ro.t on a.id = t.id set t.v = 2", errMsg)
	tk.MustExec("update rw.a join ro.t on a.id = t.id set a.v = 3")
	tk.MustExec("delete a from rw.a a join ro.t t on a.id = t.id")
}

func TestSchemaReadOnlyAlterTableSecondaryTargets(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database rw")
	tk.MustExec("create database ro")
	tk.MustExec(`create table rw.pt (
		id int primary key,
		v varchar(16)
	) partition by range (id) (
		partition p0 values less than (100)
	)`)
	tk.MustExec("create table ro.t(id int primary key, v varchar(16))")
	tk.MustExec("insert into rw.pt values (5, 'from_rw')")
	tk.MustExec("insert into ro.t values (1, 'from_ro')")
	tk.MustExec("alter database ro read only = 1")

	errMsg := "[schema:3989]Schema 'ro' is in read only mode."
	tk.MustGetErrMsg("alter table rw.pt exchange partition p0 with table ro.t", errMsg)
	tk.MustGetErrMsg("alter table rw.pt rename to ro.t2", errMsg)

	// Unqualified secondary targets must use the current database for the read-only check.
	tk.MustExec("use ro")
	tk.MustGetErrMsg("alter table rw.pt exchange partition p0 with table t", errMsg)
	tk.MustGetErrMsg("alter table rw.pt rename to t2", errMsg)

	// Rejected statements must not exchange data or move the table.
	tk.MustQuery("select * from rw.pt").Check(testkit.Rows("5 from_rw"))
	tk.MustQuery("select * from ro.t").Check(testkit.Rows("1 from_ro"))
	tk.MustGetErrCode("select * from ro.t2", errno.ErrNoSuchTable)
}

func TestPreparedAlterDefaultDatabaseUsesCurrentDB(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database ro")
	tk.MustExec("create database rw1")
	tk.MustExec("create database rw2")
	tk.MustExec("alter database ro read only = 1")

	tk.MustExec("use ro")
	tk.MustGetErrMsg("prepare alter_default_ro from 'alter database default character set latin1'", "[schema:3989]Schema 'ro' is in read only mode.")

	tk.MustExec("use rw1")
	tk.MustExec("prepare alter_default_rebind from 'alter database default character set latin1'")
	tk.MustExec("use rw2")
	tk.MustExec("execute alter_default_rebind")
	tk.MustExec("deallocate prepare alter_default_rebind")
	tk.MustQuery("select default_character_set_name from information_schema.schemata where schema_name = 'rw1'").Check(testkit.Rows("utf8mb4"))
	tk.MustQuery("select default_character_set_name from information_schema.schemata where schema_name = 'rw2'").Check(testkit.Rows("latin1"))
}

func TestAlterDBReadOnlyBlockByTxn(t *testing.T) {
	for _, observe := range []bool{true, false} {
		t.Run(fmt.Sprintf("observe=%t", observe), func(t *testing.T) {
			enableReadOnlyDDLFp(t)
			store := testkit.CreateMockStore(t)
			tk1 := testkit.NewTestKit(t, store)
			tk2 := testkit.NewTestKit(t, store)
			tk1.MustExec("create database test_db")
			tk1.MustExec("use test_db")
			tk1.MustExec("create table t (a int)")
			tk1.MustExec("begin")
			tk1.MustExec("select * from t")
			r := tk1.MustQuery("select @@tidb_current_ts").Rows()
			txnID, err := strconv.ParseInt(r[0][0].(string), 10, 64)
			require.NoError(t, err)
			scanned := make(chan struct{})
			observed := make(chan struct{})
			var scanOnce, observeOnce sync.Once
			var polls atomic.Int32
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", func(ids map[int64]struct{}) {
				if _, ok := ids[txnID]; len(ids) == 1 && ok {
					// Keep the transaction open until a later poll still sees it.
					if polls.Add(1) >= 2 && observe {
						observeOnce.Do(func() { close(observed) })
					}
					scanOnce.Do(func() { close(scanned) })
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			alterDone := make(chan error, 1)
			var wg sync.WaitGroup
			defer func() {
				tk1.Session().RollbackTxn(context.Background())
				cancel()
				waitSchemaReadOnlyWorkers(t, &wg, store)
			}()
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := tk2.ExecWithContext(ctx, "alter database test_db read only = 1")
				alterDone <- err
			}()
			select {
			case <-scanned:
			case err := <-alterDone:
				t.Fatalf("ALTER completed before observing the open transaction: %v", err)
			case <-ctx.Done():
				t.Fatal("transaction scan did not observe the open transaction before the deadline")
			}
			wait := 10 * time.Millisecond
			if observe {
				wait = time.Second
			}
			timer := time.NewTimer(wait)
			defer timer.Stop()
			observationSucceeded := false
			select {
			case <-observed:
				observationSucceeded = true
			case err := <-alterDone:
				t.Fatalf("ALTER completed before COMMIT: %v", err)
			case <-timer.C:
			case <-ctx.Done():
				t.Fatal("transaction observation exceeded the deadline")
			}
			if observe {
				select {
				case err := <-alterDone:
					t.Fatalf("ALTER completed before COMMIT: %v", err)
				default:
				}
			}
			tk1.MustExec("commit")
			select {
			case err := <-alterDone:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("ALTER did not finish after COMMIT")
			}
			require.Equal(t, observe, observationSucceeded)
			tk2.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
		})
	}
}

func TestAlterDBReadOnlyNotBlockByIrrelevantTxn(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("create database test_db")
	tk1.MustExec("create database if not exists test")
	tk1.MustExec("use test_db")
	tk1.MustExec("create table t (a int)")
	tk1.MustExec("begin")
	tk1.MustExec("select * from t")
	tk2.MustExec("alter database test read only = 1")
	tk2.MustQuery("show create database test").Check(testkit.Rows("test CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
}

func TestAccessDBInTxnAfterDDLDone(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("create database test_db")
	tk1.MustExec("create table test_db.t(a int)")
	tk1.MustExec("begin")
	tk2.MustExec("alter database test_db read only = 1")
	tk2.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
	tk1.MustGetErrMsg("select * from test_db.t", "[domain:8028]public schema test_db read only state has changed")
}

func TestReadWriteDDLNotBlockByTxn(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)

	tk1.MustExec("create database test_db")
	tk1.MustExec("create table test_db.t(a int)")
	tk1.MustExec("alter schema test_db read only = 1")
	tk1.MustExec("begin;use test_db;")
	tk1.MustExec("select * from t")
	tk2.MustExec("alter database test_db read only = 0") // won't be blocked
	tk2.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"))
}

func TestReadOnlyInMiddleState(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk3 := testkit.NewTestKit(t, store)

	tk1.MustExec("create database test_db")
	tk1.MustExec("create table test_db.t(a int)")
	tk1.MustExec("begin;use test_db;")
	tk1.MustExec("select * from t")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	alterDone := make(chan error, 1)
	observed := make(chan struct{})
	var once sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", func(ids map[int64]struct{}) {
		if len(ids) == 1 {
			once.Do(func() { close(observed) })
		}
	})
	var wg sync.WaitGroup
	defer func() { tk1.Session().RollbackTxn(context.Background()); cancel(); wg.Wait() }()
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := tk2.ExecWithContext(ctx, "alter database test_db read only = 1")
		alterDone <- err
	}()
	select {
	case <-observed:
	case err := <-alterDone:
		t.Fatalf("ALTER returned before transaction observation: %v", err)
	case <-ctx.Done():
		t.Fatal("ALTER did not observe the transaction before the deadline")
	}
	is := sessiontxn.GetTxnManager(tk3.Session()).GetTxnInfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test_db"))
	require.True(t, ok)
	require.True(t, dbInfo.ReadOnly)
	tk3.MustGetErrMsg("insert into test_db.t values (1)", "[schema:3989]Schema 'test_db' is in read only mode.")
	tk1.MustExec("commit")
	select {
	case err := <-alterDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("ALTER did not finish after transaction release")
	}
}

func TestKillBlockReadOnlyDDLTxn(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store, dom := testkit.CreateMockStoreAndDomain(t)
	sv := server.CreateMockServer(t, store)
	sv.SetDomain(dom)
	dom.InfoSyncer().SetSessionManager(sv)
	defer sv.Close()

	conn1 := server.CreateMockConn(t, sv)
	tk1 := testkit.NewTestKitWithSession(t, store, conn1.Context().Session)
	conn2 := server.CreateMockConn(t, sv)
	tk2 := testkit.NewTestKitWithSession(t, store, conn2.Context().Session)
	tk1.MustExec("use test")
	tk1.MustQuery("select @@global.tidb_enable_metadata_lock").Check(testkit.Rows("1"))
	tk1.MustExec("create table t(a int);")
	tk1.MustExec("insert into t values(1);")
	tk1.MustExec("begin")
	tk1.MustQuery("select * from t;")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	alterDone := make(chan error, 1)
	observed := make(chan struct{})
	var once sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", func(ids map[int64]struct{}) {
		if len(ids) == 1 {
			once.Do(func() { close(observed) })
		}
	})
	var wg sync.WaitGroup
	release := sync.OnceFunc(conn1.Close)
	defer func() { release(); cancel(); wg.Wait() }()
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := tk2.ExecWithContext(ctx, "alter schema test read only = 1")
		alterDone <- err
	}()
	select {
	case <-observed:
	case err := <-alterDone:
		t.Fatalf("ALTER returned before transaction observation: %v", err)
	case <-ctx.Done():
		t.Fatal("ALTER did not observe the transaction before the deadline")
	}
	release()
	select {
	case err := <-alterDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("ALTER did not finish after transaction release")
	}
}

func TestAlterSchemaReadOnlyDDLRollback(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("set global tidb_ddl_error_count_limit = 1")
	tk1.MustExec("create database test_db")
	tk1.MustExec("create table test_db.t(a int)")

	// read write -> read only, StateNone -> StatePendingReadOnly error
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStateNone", "return")
	tk1.MustGetErrMsg("alter schema test_db read only = 1", "[ddl:-1]mock error at StateNone")
	tk1.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"))
	tk1.MustExec("insert into test_db.t values (1);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStateNone")
	r := tk1.MustQuery("admin show ddl jobs where db_name = 'test_db' and job_type = 'modify schema read only'").Rows()
	require.Equal(t, r[0][4], "none")
	require.Equal(t, r[0][11], "rollback done")

	// read write -> read only, StatePendingReadOnly -> StatePublic error
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStatePendingReadOnly", "return")
	tk1.MustGetErrMsg("alter schema test_db read only = 1", "[ddl:-1]mock error at StatePendingReadOnly")
	tk1.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"))
	tk1.MustExec("insert into test_db.t values (1);")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStatePendingReadOnly")
	r = tk1.MustQuery("admin show ddl jobs 1 where db_name = 'test_db' and job_type = 'modify schema read only'").Rows()
	require.Equal(t, r[0][4], "none")
	require.Equal(t, r[0][11], "rollback done")

	// read only -> read write, error
	tk1.MustExec("alter schema test_db read only = 1")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnly2ReadWrite", "return")
	tk1.MustGetErrMsg("alter schema test_db read only = 0", "[ddl:-1]mock error at read only to read write")
	tk1.MustQuery("show create database test_db").Check(testkit.Rows("test_db CREATE DATABASE `test_db` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"))
	tk1.MustGetErrMsg("insert into test_db.t values (1);", "[schema:3989]Schema 'test_db' is in read only mode.")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnly2ReadWrite")
	r = tk1.MustQuery("admin show ddl jobs 1 where db_name = 'test_db' and job_type = 'modify schema read only'").Rows()
	require.Equal(t, r[0][4], "none")
	require.Equal(t, r[0][11], "rollback done")
}

func TestTTLDeleteError(t *testing.T) {
	enableReadOnlyDDLFp(t)
	var ttlReadOnlyError atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ttl/ttlworker/getTTLDeleteError", func(err error) {
		if err != nil && strings.Contains(err.Error(), "Schema 'test' is in read only mode") {
			ttlReadOnlyError.Store(true)
		}
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set global tidb_ttl_job_enable = off")
	tk.MustExec("create database if not exists test; use test;drop table if exists t;")
	tk.MustExec("CREATE TABLE t(id BIGINT PRIMARY KEY, ts TIMESTAMP NOT NULL) TTL = `ts` + INTERVAL 1 SECOND  TTL_JOB_INTERVAL = '1m';")
	tk.MustExec("insert into t values (1, now() - interval 10 second);")
	tk.MustExec("alter schema test read only = 1")
	tk.MustExec("set global tidb_ttl_job_enable = on")
	require.Eventually(t, func() bool {
		return ttlReadOnlyError.Load()
	}, 10*time.Second, 100*time.Millisecond)
}

func TestSchemaReadOnlyBlockFKCascadeOnDuplicateKeyUpdateAndReplace(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")

	tk.MustExec("create database ro_fk_parent")
	tk.MustExec("create database ro_fk_child")
	tk.MustExec("create table ro_fk_parent.parent(id int primary key, val int)")
	tk.MustExec("create table ro_fk_child.child(id int primary key, parent_id int, index idx_parent_id(parent_id), foreign key fk_p(parent_id) references ro_fk_parent.parent(id) on update cascade)")

	// Prepare a real cascade scenario: existing parent/child rows + the duplicate update actually changes the
	// referenced key value, so the cascade would update the read-only child schema without this fix.
	tk.MustExec("insert into ro_fk_parent.parent values (2, 200)")
	tk.MustExec("insert into ro_fk_child.child values (1, 2)")
	// A temporary table created before the schema becomes read only doesn't change the result.
	tk.MustExec("create temporary table ro_fk_child.child(a int)")
	tk.MustExec("alter schema ro_fk_child read only = 1")

	tk.MustExec("use ro_fk_parent")
	// Planning must reject the cascade as well as execution, matching other writes.
	for _, sql := range []string{
		"explain insert into parent values (2, 999) on duplicate key update id = 3, val = 999",
		"prepare ro_fk_insert from 'insert into parent values (2, 999) on duplicate key update id = 3, val = 999'",
	} {
		tk.MustGetErrMsg(sql, "[schema:3989]Schema 'ro_fk_child' is in read only mode.")
	}
	tk.MustGetErrMsg("insert into parent values (2, 999) on duplicate key update id = 3, val = 999",
		"[schema:3989]Schema 'ro_fk_child' is in read only mode.")

	tk.MustQuery("select * from ro_fk_parent.parent").Check(testkit.Rows("2 200"))
	testkit.NewTestKit(t, store).MustQuery("select * from ro_fk_child.child").Check(testkit.Rows("1 2"))

	// Cover the REPLACE code path as well (p.IsReplace branch in foreign_key.go).
	tk = testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("create database ro_fk_parent_replace")
	tk.MustExec("create database ro_fk_child_replace")
	tk.MustExec("create table ro_fk_parent_replace.parent(id int primary key, val int)")
	tk.MustExec("create table ro_fk_child_replace.child(id int primary key, parent_id int, index idx_parent_id(parent_id), foreign key fk_p(parent_id) references ro_fk_parent_replace.parent(id) on delete set null)")

	// REPLACE on parent will delete the duplicated row first, which triggers the ON DELETE SET NULL cascade.
	tk.MustExec("insert into ro_fk_parent_replace.parent values (1, 100)")
	tk.MustExec("insert into ro_fk_child_replace.child values (1, 1)")
	tk.MustExec("alter schema ro_fk_child_replace read only = 1")

	tk.MustExec("use ro_fk_parent_replace")
	tk.MustGetErrMsg("replace into parent values (1, 111)",
		"[schema:3989]Schema 'ro_fk_child_replace' is in read only mode.")

	tk.MustQuery("select * from ro_fk_parent_replace.parent").Check(testkit.Rows("1 100"))
	tk.MustQuery("select * from ro_fk_child_replace.child").Check(testkit.Rows("1 1"))
}

func TestForeignKeyReadOnlyChild(t *testing.T) {
	enableReadOnlyDDLFp(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database rw")
	tk.MustExec("use rw")
	tk.MustExec("create database ro")
	tk.MustExec("create table p(id int primary key, a int)")
	tk.MustExec("create table other(id int)")
	tk.MustExec("create table ro.c(pid int, foreign key(pid) references rw.p(id))")
	tk.MustExec("alter database ro read only = 1")
	admin := testkit.NewTestKit(t, store)
	admin.MustExec("create user writer")
	admin.MustExec("grant all privileges on *.* to writer")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "writer", Hostname: "%"}, nil, nil, nil))
	for _, sql := range []string{
		"rename table p to q",
		"rename table p to q, other to other2",
		"alter table p change id k int",
		"alter table p change id k int, add column b int",
	} {
		t.Run(sql, func(t *testing.T) {
			tk.MustGetErrCode(sql, errno.ErrSchemaInReadOnlyMode)
		})
	}
	for _, tc := range []struct {
		sql    string
		action model.ActionType
	}{
		{"alter table rw.p rename column id to k", model.ActionModifyColumn},
		{"alter table rw.p rename column id to id2, add column extra int", model.ActionMultiSchemaChange},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			var covered atomic.Bool
			checkTargets := func(job *model.Job) {
				if job.Type != tc.action {
					return
				}
				var parent, child bool
				for _, target := range job.InvolvingSchemaInfo {
					if target.Mode != model.ExclusiveInvolving {
						continue
					}
					switch {
					case target.Database == "rw" && target.Table == "p":
						parent = true
					case target.Database == "ro" && target.Table == "c":
						child = true
					}
				}
				covered.Store(parent && child)
			}
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", checkTargets)
			tk.MustGetErrCode(tc.sql, errno.ErrSchemaInReadOnlyMode)
			require.True(t, covered.Load())
		})
	}
	// Simulate a job built before the child existed. Check that it originally
	// covered the child, then remove it to exercise cancellation after the
	// owner has staged the parent renames in its transaction.
	t.Run("stale rename scope", func(t *testing.T) {
		var moved atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRenameLabelRules", func() {
			moved.Store(true)
		})
		var covered atomic.Bool
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionRenameTables || job.IsDone() {
				return
			}
			for i, target := range job.InvolvingSchemaInfo {
				if target.Database == "ro" && target.Table == "c" && target.Mode == model.ExclusiveInvolving {
					covered.Store(true)
					job.InvolvingSchemaInfo = append(job.InvolvingSchemaInfo[:i], job.InvolvingSchemaInfo[i+1:]...)
					break
				}
			}
		})
		tk.MustGetErrCode("rename table p to q, other to other2", errno.ErrSchemaInReadOnlyMode)
		require.False(t, moved.Load())
		require.True(t, covered.Load())
		tk.MustQuery("select id from other").Check(testkit.Rows())
	})
	tk.MustExec("alter table p change a a2 int")
	check := func(parent, col string) {
		tk.MustQuery("select referenced_table_name, referenced_column_name from information_schema.key_column_usage where table_schema='ro' and table_name='c' and referenced_table_name is not null").Check(testkit.Rows(parent + " " + col))
		tk.MustQuery("select " + col + " from " + parent).Check(testkit.Rows())
	}
	check("p", "id")
	// A rename chain that restores the original name leaves the child untouched.
	tk.MustExec("rename table p to tmp, tmp to p")
	admin.MustExec("grant restricted_replica_writer_admin on *.* to writer")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "writer", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("rename table rw.p to rw.q")
	tk.MustExec("alter table rw.q change id k int")
	check("q", "k")

	t.Run("late child", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		other := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create database ro_late")
		tk.MustExec("create table p_late(id int unique)")
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", func() {
			other.MustExec("create table ro_late.c(pid int, foreign key(pid) references test.p_late(id))")
			other.MustExec("alter database ro_late read only = 1")
		})
		// Simulate a child created after the job's write targets were collected.
		var sawFlag atomic.Bool
		var jobID atomic.Int64
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionModifyColumn {
				job.InvolvingSchemaInfo = nil
				jobID.Store(job.ID)
				info, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(job.SchemaID, job.TableID)
				if err == nil && mysql.HasPreventNullInsertFlag(info.Columns[0].GetFlag()) {
					sawFlag.Store(true)
				}
			}
		})
		tk.MustGetErrCode("alter table p_late change id k int not null", errno.ErrSchemaInReadOnlyMode)
		require.True(t, sawFlag.Load())
		history, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, err)
		require.Equal(t, model.JobStateRollbackDone, history.State)
		// Rollback must remove the temporary NULL write restriction.
		tk.MustExec("insert into p_late(id) values (null)")
		tk.MustQuery("select referenced_column_name from information_schema.key_column_usage " +
			"where table_schema='ro_late' and table_name='c' and referenced_table_name is not null").
			Check(testkit.Rows("id"))
	})
}
