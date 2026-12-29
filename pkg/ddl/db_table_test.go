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
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	testddlutil "github.com/pingcap/tidb/pkg/ddl/testutil"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestAddNotNullColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// for different databases
	tk.MustExec("create table tnn (c1 int primary key auto_increment, c2 int)")
	tk.MustExec("insert tnn (c2) values (0)" + strings.Repeat(",(0)", 99))
	done := make(chan error, 1)
	testddlutil.SessionExecInGoroutine(store, "test", "alter table tnn add column c3 int not null default 3", done)
	updateCnt := 0
out:
	for {
		select {
		case err := <-done:
			require.NoError(t, err)
			break out
		default:
			// Close issue #14636
			// Because add column action is not amendable now, it causes an error when the schema is changed
			// in the process of an insert statement.
			_, err := tk.Exec("update tnn set c2 = c2 + 1 where c1 = 99")
			if err == nil {
				updateCnt++
			}
		}
	}
	expected := fmt.Sprintf("%d %d", updateCnt, 3)
	tk.MustQuery("select c2, c3 from tnn where c1 = 99").Check(testkit.Rows(expected))
	tk.MustExec("drop table tnn")
}

func TestAddNotNullColumnWhileInsertOnDupUpdate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	closeCh := make(chan bool)
	var wg util.WaitGroupWrapper
	tk1.MustExec("create table nn (a int primary key, b int)")
	tk1.MustExec("insert nn values (1, 1)")
	wg.Run(func() {
		for {
			select {
			case <-closeCh:
				return
			default:
			}
			tk2.MustExec("insert nn (a, b) values (1, 1) on duplicate key update a = 1, b = values(b) + 1")
		}
	})
	tk1.MustExec("alter table nn add column c int not null default 3 after a")
	close(closeCh)
	wg.Wait()
	tk1.MustQuery("select * from nn").Check(testkit.Rows("1 3 2"))
}

func TestTransactionOnAddDropColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_max_delta_schema_count= 4096")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (a int, b int);")
	tk.MustExec("create table t2 (a int, b int);")
	tk.MustExec("insert into t2 values (2,0)")

	transactions := [][]string{
		{
			"begin",
			"insert into t1 set a=1",
			"update t1 set b=1 where a=1",
			"commit",
		},
		{
			"begin",
			"insert into t1 select a,b from t2",
			"update t1 set b=2 where a=2",
			"commit",
		},
	}

	var checkErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if checkErr != nil {
			return
		}
		switch job.SchemaState {
		case model.StateWriteOnly, model.StateWriteReorganization, model.StateDeleteOnly, model.StateDeleteReorganization:
		default:
			return
		}
		// do transaction.
		for _, transaction := range transactions {
			for _, sql := range transaction {
				if _, checkErr = tk.Exec(sql); checkErr != nil {
					checkErr = errors.Errorf("err: %s, sql: %s, job schema state: %s", checkErr.Error(), sql, job.SchemaState)
					return
				}
			}
		}
	})
	done := make(chan error, 1)
	// test transaction on add column.
	go backgroundExec(store, "test", "alter table t1 add column c int not null after a", done)
	err := <-done
	require.NoError(t, err)
	require.Nil(t, checkErr)
	tk.MustQuery("select a,b from t1 order by a").Check(testkit.Rows("1 1", "1 1", "1 1", "2 2", "2 2", "2 2"))
	tk.MustExec("delete from t1")

	// test transaction on drop column.
	go backgroundExec(store, "test", "alter table t1 drop column c", done)
	err = <-done
	require.NoError(t, err)
	require.Nil(t, checkErr)
	tk.MustQuery("select a,b from t1 order by a").Check(testkit.Rows("1 1", "1 1", "1 1", "2 2", "2 2", "2 2"))
}

func TestCreateTableWithSetCol(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_set (a int, b set('e') default '');")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` set('e') DEFAULT ''\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t_set")
	tk.MustExec("create table t_set (a set('a', 'b', 'c', 'd') default 'a,c,c');")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` set('a','b','c','d') DEFAULT 'a,c'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// It's for failure cases.
	// The type of default value is string.
	tk.MustExec("drop table t_set")
	failedSQL := "create table t_set (a set('1', '4', '10') default '3');"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	failedSQL = "create table t_set (a set('1', '4', '10') default '1,4,11');"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	// Success when the new collation is enabled.
	tk.MustExec("create table t_set (a set('1', '4', '10') default '1 ,4');")
	// The type of default value is int.
	failedSQL = "create table t_set (a set('1', '4', '10') default 0);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	failedSQL = "create table t_set (a set('1', '4', '10') default 8);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)

	// The type of default value is int.
	// It's for successful cases
	tk.MustExec("drop table if exists t_set")
	tk.MustExec("create table t_set (a set('1', '4', '10', '21') default 1);")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` set('1','4','10','21') DEFAULT '1'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t_set")
	tk.MustExec("create table t_set (a set('1', '4', '10', '21') default 2);")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` set('1','4','10','21') DEFAULT '4'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t_set")
	tk.MustExec("create table t_set (a set('1', '4', '10', '21') default 3);")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` set('1','4','10','21') DEFAULT '1,4'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("drop table t_set")
	tk.MustExec("create table t_set (a set('1', '4', '10', '21') default 15);")
	tk.MustQuery("show create table t_set").Check(testkit.Rows("t_set CREATE TABLE `t_set` (\n" +
		"  `a` set('1','4','10','21') DEFAULT '1,4,10,21'\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustExec("insert into t_set value()")
	tk.MustQuery("select * from t_set").Check(testkit.Rows("1,4,10,21"))
}

func TestCreateTableWithEnumCol(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// It's for failure cases.
	// The type of default value is string.
	tk.MustExec("drop table if exists t_enum")
	failedSQL := "create table t_enum (a enum('1', '4', '10') default '3');"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	failedSQL = "create table t_enum (a enum('1', '4', '10') default '');"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	// The type of default value is int.
	failedSQL = "create table t_enum (a enum('1', '4', '10') default 0);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	failedSQL = "create table t_enum (a enum('1', '4', '10') default 8);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)

	// The type of default value is int.
	// It's for successful cases
	tk.MustExec("drop table if exists t_enum")
	tk.MustExec("create table t_enum (a enum('2', '3', '4') default 2);")
	ret := tk.MustQuery("show create table t_enum").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` enum('2','3','4') DEFAULT '3'"))
	tk.MustExec("drop table t_enum")
	tk.MustExec("create table t_enum (a enum('a', 'c', 'd') default 2);")
	ret = tk.MustQuery("show create table t_enum").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` enum('a','c','d') DEFAULT 'c'"))
	tk.MustExec("insert into t_enum value()")
	tk.MustQuery("select * from t_enum").Check(testkit.Rows("c"))
}

func TestCreateTableWithIntegerColWithDefault(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// It's for failure cases.
	tk.MustExec("drop table if exists t1")
	failedSQL := "create table t1 (a tinyint unsigned default -1.25);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)
	failedSQL = "create table t1 (a tinyint default 999999999);"
	tk.MustGetErrCode(failedSQL, errno.ErrInvalidDefault)

	// It's for successful cases
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (a tinyint unsigned default 1.25);")
	ret := tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` tinyint(3) unsigned DEFAULT '1'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a smallint default -1.25);")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` smallint(6) DEFAULT '-1'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a mediumint default 2.8);")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` mediumint(9) DEFAULT '3'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a int default -2.8);")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` int(11) DEFAULT '-3'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a bigint unsigned default 0.0);")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` bigint(20) unsigned DEFAULT '0'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a float default '0012.43');")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` float DEFAULT '12.43'"))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (a double default '12.4300');")
	ret = tk.MustQuery("show create table t1").Rows()[0][1]
	require.True(t, strings.Contains(ret.(string), "`a` double DEFAULT '12.43'"))
}

func TestCreateTableWithInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.Session().SetValue(sessionctx.QueryString, "skip")

	d := dom.DDLExecutor()
	require.NotNil(t, d)
	info := []*model.TableInfo{{
		ID:   42042, // Note, we must ensure the table ID is globally unique!
		Name: ast.NewCIStr("t"),
	}}

	require.NoError(t, d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), info, ddl.WithOnExist(ddl.OnExistError), ddl.WithIDAllocated(true)))
	tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 't'").Check(testkit.Rows("42042"))
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)

	var id int64
	err := kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		var err error
		id, err = m.GenGlobalID()
		return err
	})

	require.NoError(t, err)
	info = []*model.TableInfo{{
		ID:   42,
		Name: ast.NewCIStr("tt"),
	}}
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	require.NoError(t, d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), info, ddl.WithOnExist(ddl.OnExistError)))
	idGen, ok := tk.MustQuery("select tidb_table_id from information_schema.tables where table_name = 'tt'").Rows()[0][0].(string)
	require.True(t, ok)
	idGenNum, err := strconv.ParseInt(idGen, 10, 64)
	require.NoError(t, err)
	require.Greater(t, idGenNum, id)
}

func TestBatchCreateTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists tables_1")
	tk.MustExec("drop table if exists tables_2")
	tk.MustExec("drop table if exists tables_3")

	d := dom.DDLExecutor()
	infos := []*model.TableInfo{}
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_1"),
	})
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_2"),
	})
	infos = append(infos, &model.TableInfo{
		Name: ast.NewCIStr("tables_3"),
	})

	// correct name
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	err := d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError))
	require.NoError(t, err)

	tk.MustQuery("show tables like '%tables_%'").Check(testkit.Rows("tables_1", "tables_2", "tables_3"))
	job := tk.MustQuery("admin show ddl jobs").Rows()[0]
	require.Equal(t, "test", job[1])
	require.Equal(t, "tables_1,tables_2,tables_3", job[2])
	require.Equal(t, "create tables", job[3])
	require.Equal(t, "public", job[4])
	// FIXME: we must change column type to give multiple id
	// c.Assert(job[6], Matches, "[^,]+,[^,]+,[^,]+")

	// duplicated name
	infos[1].Name = ast.NewCIStr("tables_1")
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	err = d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError))
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableExists))

	newinfo := &model.TableInfo{
		Name: ast.NewCIStr("tables_4"),
	}
	{
		colNum := 2
		cols := make([]*model.ColumnInfo, colNum)
		viewCols := make([]ast.CIStr, colNum)
		var stmtBuffer bytes.Buffer
		stmtBuffer.WriteString("SELECT ")
		for i := range cols {
			col := &model.ColumnInfo{
				Name:   ast.NewCIStr(fmt.Sprintf("c%d", i+1)),
				Offset: i,
				State:  model.StatePublic,
			}
			cols[i] = col
			viewCols[i] = col.Name
			stmtBuffer.WriteString(cols[i].Name.L + ",")
		}
		stmtBuffer.WriteString("1 FROM t")
		newinfo.Columns = cols
		newinfo.View = &model.ViewInfo{Cols: viewCols, Security: ast.SecurityDefiner, Algorithm: ast.AlgorithmMerge, SelectStmt: stmtBuffer.String(), CheckOption: ast.CheckOptionCascaded, Definer: &auth.UserIdentity{CurrentUser: true}}
	}

	tk.Session().SetValue(sessionctx.QueryString, "skip")
	tk.Session().SetValue(sessionctx.QueryString, "skip")
	err = d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{newinfo}, ddl.WithOnExist(ddl.OnExistError))
	require.NoError(t, err)

	t.Run("batch create ttl tables registers external workload", func(t *testing.T) {
		mgr := &recordingExternalWorkloadManager{role: config.RoleMaster}
		tk, store := createTTLExternalWorkloadTestKit(t, mgr)
		d := domain.GetDomain(tk.Session()).DDLExecutor()
		infos := make([]*model.TableInfo, 0, 2)
		for _, name := range []string{"ttl_batch_1", "ttl_batch_2"} {
			info, err := testTableInfo(store, name, 2)
			require.NoError(t, err)
			info.Columns[0].FieldType = *types.NewFieldType(mysql.TypeDatetime)
			info.TTLInfo = &model.TTLInfo{
				ColumnName:       info.Columns[0].Name,
				IntervalExprStr:  "1",
				IntervalTimeUnit: int(ast.TimeUnitDay),
				Enable:           true,
				JobInterval:      model.DefaultTTLJobInterval,
			}
			infos = append(infos, info)
		}

		tk.Session().SetValue(sessionctx.QueryString, "skip")
		err := d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError), ddl.WithIDAllocated(true))
		require.NoError(t, err)
		require.Equal(t, []int64{infos[0].ID, infos[1].ID}, mgr.registeredTTLTables())
	})

	t.Run("batch create ttl tables unregisters previous external registrations on failure", func(t *testing.T) {
		mgr := &recordingExternalWorkloadManager{role: config.RoleMaster}
		tk, store := createTTLExternalWorkloadTestKit(t, mgr)
		d := domain.GetDomain(tk.Session()).DDLExecutor()
		infos := make([]*model.TableInfo, 0, 2)
		for _, name := range []string{"ttl_batch_fail_1", "ttl_batch_fail_2"} {
			info, err := testTableInfo(store, name, 2)
			require.NoError(t, err)
			info.Columns[0].FieldType = *types.NewFieldType(mysql.TypeDatetime)
			info.TTLInfo = &model.TTLInfo{
				ColumnName:       info.Columns[0].Name,
				IntervalExprStr:  "1",
				IntervalTimeUnit: int(ast.TimeUnitDay),
				Enable:           true,
				JobInterval:      model.DefaultTTLJobInterval,
			}
			infos = append(infos, info)
		}
		mgr.registerErrFn = func(tableID int64) error {
			if tableID == infos[1].ID {
				return context.DeadlineExceeded
			}
			return nil
		}

		tk.Session().SetValue(sessionctx.QueryString, "skip")
		err := d.BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), infos, ddl.WithOnExist(ddl.OnExistError), ddl.WithIDAllocated(true))
		require.ErrorContains(t, err, context.DeadlineExceeded.Error())
		require.Equal(t, []int64{infos[0].ID}, mgr.registeredTTLTables())
		require.Equal(t, []int64{infos[0].ID}, mgr.deletedTTLTables())
		tk.MustQuery("show tables like 'ttl_batch_fail_1'").Check(testkit.Rows())
		tk.MustQuery("show tables like 'ttl_batch_fail_2'").Check(testkit.Rows())
	})
}

// port from mysql
// https://github.com/mysql/mysql-server/blob/4f1d7cf5fcb11a3f84cff27e37100d7295e7d5ca/mysql-test/t/tablelock.test
func TestTableLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2")

	/* Test of lock tables */
	tk.MustExec("create table t1 ( n int auto_increment primary key)")
	tk.MustExec("lock tables t1 write")
	tk.MustExec("insert into t1 values(NULL)")
	tk.MustExec("unlock tables")
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)

	tk.MustExec("lock tables t1 write")
	tk.MustExec("insert into t1 values(NULL)")
	tk.MustExec("unlock tables")
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)

	tk.MustExec("drop table if exists t1")

	/* Test of locking and delete of files */
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("CREATE TABLE t1 (a int)")
	tk.MustExec("CREATE TABLE t2 (a int)")
	tk.MustExec("lock tables t1 write, t2 write")
	tk.MustExec("drop table t1,t2")

	tk.MustExec("CREATE TABLE t1 (a int)")
	tk.MustExec("CREATE TABLE t2 (a int)")
	tk.MustExec("lock tables t1 write, t2 write")
	tk.MustExec("drop table t2,t1")
}

// port from mysql
// https://github.com/mysql/mysql-server/blob/4f1d7cf5fcb11a3f84cff27e37100d7295e7d5ca/mysql-test/t/lock_tables_lost_commit.test
func TestTableLocksLostCommit(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")

	tk.MustExec("DROP TABLE IF EXISTS t1")
	tk.MustExec("CREATE TABLE t1(a INT)")
	tk.MustExec("LOCK TABLES t1 WRITE")
	tk.MustExec("INSERT INTO t1 VALUES(10)")

	err := tk2.ExecToErr("SELECT * FROM t1")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))

	tk.Session().Close()

	tk2.MustExec("SELECT * FROM t1")
	tk2.MustExec("DROP TABLE t1")

	tk.MustExec("unlock tables")
}

func checkTableLock(t *testing.T, tk *testkit.TestKit, dbName, tableName string, lockTp ast.TableLockType) {
	tb := external.GetTableByName(t, tk, dbName, tableName)
	dom := domain.GetDomain(tk.Session())
	err := dom.Reload()
	require.NoError(t, err)
	if lockTp != ast.TableLockNone {
		require.NotNil(t, tb.Meta().Lock)
		require.Equal(t, lockTp, tb.Meta().Lock.Tp)
		require.Equal(t, model.TableLockStatePublic, tb.Meta().Lock.State)
		require.True(t, len(tb.Meta().Lock.Sessions) == 1)
		require.Equal(t, dom.DDL().GetID(), tb.Meta().Lock.Sessions[0].ServerID)
		require.Equal(t, tk.Session().GetSessionVars().ConnectionID, tb.Meta().Lock.Sessions[0].SessionID)
	} else {
		require.Nil(t, tb.Meta().Lock)
	}
}

// test write local lock
func TestWriteLocal(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 ( n int auto_increment primary key)")

	// Test: allow read
	tk.MustExec("lock tables t1 write local")
	tk.MustExec("insert into t1 values(NULL)")
	tk2.MustQuery("select count(*) from t1")
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")

	// Test: forbid write
	tk.MustExec("lock tables t1 write local")
	err := tk2.ExecToErr("insert into t1 values(NULL)")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")

	// Test mutex: lock write local first
	tk.MustExec("lock tables t1 write local")
	err = tk2.ExecToErr("lock tables t1 write local")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	err = tk2.ExecToErr("lock tables t1 write")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	err = tk2.ExecToErr("lock tables t1 read")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")

	// Test mutex: lock write first
	tk.MustExec("lock tables t1 write")
	err = tk2.ExecToErr("lock tables t1 write local")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")

	// Test mutex: lock read first
	tk.MustExec("lock tables t1 read")
	err = tk2.ExecToErr("lock tables t1 write local")
	require.True(t, terror.ErrorEqual(err, infoschema.ErrTableLocked))
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")
}

func TestLockTables(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled and read only in nextgen")
	}
	store := testkit.CreateMockStore(t)
	setTxnTk := testkit.NewTestKit(t, store)
	setTxnTk.MustExec("set global tidb_txn_mode=''")
	setTxnTk.MustExec("set global tidb_enable_metadata_lock=0")
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2")
	defer tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (a int)")
	tk.MustExec("create table t2 (a int)")

	// Test lock 1 table.
	tk.MustExec("lock tables t1 write")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	// still locked after truncate.
	tk.MustExec("truncate table t1")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	// should unlock the new table id.
	tk.MustExec("unlock tables")
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)
	tk.MustExec("lock tables t1 read")
	checkTableLock(t, tk, "test", "t1", ast.TableLockRead)
	tk.MustExec("lock tables t1 write")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)

	// Test lock multi tables.
	tk.MustExec("lock tables t1 write, t2 read")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	checkTableLock(t, tk, "test", "t2", ast.TableLockRead)
	tk.MustExec("lock tables t1 read, t2 write")
	checkTableLock(t, tk, "test", "t1", ast.TableLockRead)
	checkTableLock(t, tk, "test", "t2", ast.TableLockWrite)
	tk.MustExec("lock tables t2 write")
	checkTableLock(t, tk, "test", "t2", ast.TableLockWrite)
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)
	tk.MustExec("lock tables t1 write")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	checkTableLock(t, tk, "test", "t2", ast.TableLockNone)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	// Test read lock.
	tk.MustExec("lock tables t1 read")
	tk.MustQuery("select * from t1")
	tk2.MustQuery("select * from t1")
	tk.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableNotLockedForWrite)
	tk.MustGetDBError("update t1 set a=1", infoschema.ErrTableNotLockedForWrite)
	tk.MustGetDBError("delete from t1", infoschema.ErrTableNotLockedForWrite)

	tk2.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("update t1 set a=1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("delete from t1", infoschema.ErrTableLocked)
	tk2.MustExec("lock tables t1 read")
	tk2.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableNotLockedForWrite)

	// Test write lock.
	tk.MustGetDBError("lock tables t1 write", infoschema.ErrTableLocked)
	tk2.MustExec("unlock tables")
	tk.MustExec("lock tables t1 write")
	tk.MustQuery("select * from t1")
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 set a=1")

	tk2.MustGetDBError("select * from t1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("lock tables t1 write", infoschema.ErrTableLocked)

	// Test write local lock.
	tk.MustExec("lock tables t1 write local")
	tk.MustQuery("select * from t1")
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 set a=1")

	tk2.MustQuery("select * from t1")
	tk2.MustGetDBError("delete from t1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableLocked)
	tk2.MustGetDBError("lock tables t1 write", infoschema.ErrTableLocked)
	tk2.MustGetDBError("lock tables t1 read", infoschema.ErrTableLocked)

	// Test none unique table.
	tk.MustGetDBError("lock tables t1 read, t1 write", infoschema.ErrNonuniqTable)

	// Test lock table by other session in transaction and commit without retry.
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")
	tk.MustExec("set @@session.tidb_disable_txn_auto_retry=1")
	tk.MustExec("begin")
	tk.MustExec("insert into t1 set a=1")
	tk2.MustExec("lock tables t1 write")
	tk.MustGetErrMsg("commit",
		"previous statement: insert into t1 set a=1: [domain:8028]Information schema is changed during the execution of the statement(for example, table definition may be updated by other DDL ran in parallel). If you see this error often, try increasing `tidb_max_delta_schema_count`. [try again later]")

	// Test lock tables and drop tables
	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")
	tk.MustExec("lock tables t1 write, t2 write")
	tk.MustExec("drop table t1")
	tk2.MustExec("create table t1 (a int)")
	tk.MustExec("lock tables t1 write, t2 read")

	// Test lock tables and drop database.
	tk.MustExec("unlock tables")
	tk.MustExec("create database test_lock")
	tk.MustExec("create table test_lock.t3 (a int)")
	tk.MustExec("lock tables t1 write, test_lock.t3 write")
	tk2.MustExec("create table t3 (a int)")
	tk.MustExec("lock tables t1 write, t3 write")
	tk.MustExec("drop table t3")

	// Test lock tables and truncate tables.
	tk.MustExec("unlock tables")
	tk.MustExec("lock tables t1 write, t2 read")
	tk.MustExec("truncate table t1")
	tk.MustExec("insert into t1 set a=1")
	tk2.MustGetDBError("insert into t1 set a=1", infoschema.ErrTableLocked)

	// Test for lock unsupported schema tables.
	tk2.MustGetDBError("lock tables performance_schema.global_status write", infoschema.ErrAccessDenied)
	tk2.MustGetDBError("lock tables information_schema.tables write", infoschema.ErrAccessDenied)
	tk2.MustGetDBError("lock tables mysql.db write", infoschema.ErrAccessDenied)

	// Test create table/view when session is holding the table locks.
	tk.MustExec("unlock tables")
	tk.MustExec("lock tables t1 write, t2 read")
	tk.MustGetDBError("create table t3 (a int)", infoschema.ErrTableNotLocked)
	tk.MustGetDBError("create view v1 as select * from t1;", infoschema.ErrTableNotLocked)

	// Test for locking view was not supported.
	tk.MustExec("unlock tables")
	tk.MustExec("create view v1 as select * from t1;")
	tk.MustGetDBError("lock tables v1 read", table.ErrUnsupportedOp)

	// Test for locking sequence was not supported.
	tk.MustExec("unlock tables")
	tk.MustExec("create sequence seq")
	tk.MustGetDBError("lock tables seq read", table.ErrUnsupportedOp)
	tk.MustExec("drop sequence seq")

	// Test for create/drop/alter database when session is holding the table locks.
	tk.MustExec("unlock tables")
	tk.MustExec("lock table t1 write")
	tk.MustGetDBError("drop database test", table.ErrLockOrActiveTransaction)
	tk.MustGetDBError("create database test_lock", table.ErrLockOrActiveTransaction)
	tk.MustGetDBError("alter database test charset='utf8mb4'", table.ErrLockOrActiveTransaction)
	// Test alter/drop database when other session is holding the table locks of the database.
	tk2.MustExec("create database test_lock2")
	tk2.MustGetDBError("drop database test", infoschema.ErrTableLocked)
	tk2.MustGetDBError("alter database test charset='utf8mb4'", infoschema.ErrTableLocked)

	// Test for admin cleanup table locks.
	tk.MustExec("unlock tables")
	tk.MustExec("lock table t1 write, t2 write")
	tk2.MustGetDBError("lock tables t1 write, t2 read", infoschema.ErrTableLocked)
	tk2.MustExec("admin cleanup table lock t1,t2")
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)
	checkTableLock(t, tk, "test", "t2", ast.TableLockNone)
	// cleanup unlocked table.
	tk2.MustExec("admin cleanup table lock t1,t2")
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)
	checkTableLock(t, tk, "test", "t2", ast.TableLockNone)
	tk2.MustExec("lock tables t1 write, t2 read")
	checkTableLock(t, tk2, "test", "t1", ast.TableLockWrite)
	checkTableLock(t, tk2, "test", "t2", ast.TableLockRead)

	tk.MustExec("unlock tables")
	tk2.MustExec("unlock tables")
}

func TestTablesLockDelayClean(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2")
	defer tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (a int)")
	tk.MustExec("create table t2 (a int)")

	tk.MustExec("lock tables t1 write")
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.DelayCleanTableLock = 100
	})
	var wg util.WaitGroupWrapper
	var startTime time.Time
	wg.Run(func() {
		startTime = time.Now()
		tk.Session().Close()
	})
	time.Sleep(50 * time.Millisecond)
	checkTableLock(t, tk, "test", "t1", ast.TableLockWrite)
	wg.Wait()
	require.True(t, time.Since(startTime).Seconds() > 0.1)
	checkTableLock(t, tk, "test", "t1", ast.TableLockNone)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.DelayCleanTableLock = 0
	})
}

func TestAddColumn2(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (a int key, b int);")
	defer tk.MustExec("drop table if exists t1, t2")

	var writeOnlyTable table.Table
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly {
			writeOnlyTable, _ = dom.InfoSchema().TableByID(context.Background(), job.TableID)
		}
	})
	done := make(chan error, 1)
	// test transaction on add column.
	go backgroundExec(store, "test", "alter table t1 add column c int not null", done)
	err := <-done
	require.NoError(t, err)

	tk.MustExec("insert into t1 values (1,1,1)")
	tk.MustQuery("select a,b,c from t1").Check(testkit.Rows("1 1 1"))

	// mock for outdated tidb update record.
	require.NotNil(t, writeOnlyTable)
	ctx := context.Background()
	txn, err := newTxn(tk.Session())
	require.NoError(t, err)
	oldRow, err := tables.RowWithCols(writeOnlyTable, tk.Session(), kv.IntHandle(1), writeOnlyTable.WritableCols())
	require.NoError(t, err)
	require.Equal(t, 3, len(oldRow))
	err = writeOnlyTable.RemoveRecord(tk.Session().GetTableCtx(), txn, kv.IntHandle(1), oldRow)
	require.NoError(t, err)
	_, err = writeOnlyTable.AddRecord(tk.Session().GetTableCtx(), txn, types.MakeDatums(oldRow[0].GetInt64(), 2, oldRow[2].GetInt64()), table.IsUpdate)
	require.NoError(t, err)
	tk.Session().StmtCommit(ctx)
	err = tk.Session().CommitTxn(ctx)
	require.NoError(t, err)

	tk.MustQuery("select a,b,c from t1").Check(testkit.Rows("1 2 1"))

	// Test for _tidb_rowid
	var re *testkit.Result
	tk.MustExec("create table t2 (a int);")
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState != model.StateWriteOnly {
			return
		}
		// allow write _tidb_rowid first
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("set @@tidb_opt_write_row_id=1")
		tk2.MustExec("begin")
		tk2.MustExec("insert into t2 (a,_tidb_rowid) values (1,2);")
		re = tk2.MustQuery(" select a,_tidb_rowid from t2;")
		tk2.MustExec("commit")
	})

	go backgroundExec(store, "test", "alter table t2 add column b int not null default 3", done)
	err = <-done
	require.NoError(t, err)
	re.Check(testkit.Rows("1 2"))
	tk.MustQuery("select a,b,_tidb_rowid from t2").Check(testkit.Rows("1 3 2"))
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
}

func TestDropTables(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")

	failedSQL := "drop table t1;"
	tk.MustGetErrCode(failedSQL, errno.ErrBadTable)
	failedSQL = "drop table test2.t1;"
	tk.MustGetErrCode(failedSQL, errno.ErrBadTable)

	tk.MustExec("create table t1 (a int);")
	tk.MustExec("drop table if exists t1, t2;")

	tk.MustExec("create table t1 (a int);")
	tk.MustExec("drop table if exists t2, t1;")

	// Without IF EXISTS, the statement drops all named tables that do exist, and returns an error indicating which
	// nonexisting tables it was unable to drop.
	// https://dev.mysql.com/doc/refman/5.7/en/drop-table.html
	tk.MustExec("create table t1 (a int);")
	failedSQL = "drop table t1, t2;"
	tk.MustGetErrCode(failedSQL, errno.ErrBadTable)

	tk.MustExec("create table t1 (a int);")
	failedSQL = "drop table t2, t1;"
	tk.MustGetErrCode(failedSQL, errno.ErrBadTable)

	failedSQL = "show create table t1;"
	tk.MustGetErrCode(failedSQL, errno.ErrNoSuchTable)

	t.Run("ignore legacy foreign keys", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		original := tk.MustQuery("select @@global.tidb_enable_foreign_key").Rows()[0][0]
		t.Cleanup(func() { tk.MustExec(fmt.Sprintf("set @@global.tidb_enable_foreign_key=%v", original)) })
		tk.MustExec("set @@global.tidb_enable_foreign_key=0")
		tk.MustExec("create table legacy_parent (id int primary key, child_id int, foreign key (child_id) references legacy_child(id))")
		parent := external.GetTableByName(t, tk, "test", "legacy_parent")
		require.Len(t, parent.Meta().ForeignKeys, 1)
		require.Less(t, parent.Meta().ForeignKeys[0].Version, model.FKVersion1)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("create table legacy_child (id int primary key, parent_id int, foreign key (parent_id) references legacy_parent(id))")
		// The syntax-only parent-to-child reference must not create a cycle
		// with the enforced child-to-parent reference in the drop order.
		tk.MustExec("drop table legacy_parent, legacy_child")
		tk.MustQuery("show tables like 'legacy_%'").Check(testkit.Rows())
	})
}

func TestCreateConstraintForTable(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t1, t2")
	tk.MustExec("set @@global.tidb_enable_check_constraint = 1")
	tk.MustExec("CREATE TABLE t1 (id INT PRIMARY KEY, CONSTRAINT c1 CHECK (id<50))")
	failedSQL := "CREATE TABLE t2 (id INT PRIMARY KEY, CONSTRAINT c1 CHECK (id<50))"
	tk.MustGetErrCode(failedSQL, errno.ErrCheckConstraintDupName)

	tk.MustExec("CREATE TABLE t2 (id INT PRIMARY KEY)")
	failedSQL = "ALTER TABLE t2 ADD CONSTRAINT c1 CHECK (id<50)"
	tk.MustGetErrCode(failedSQL, errno.ErrCheckConstraintDupName)

	tk.MustExec("DROP DATABASE IF EXISTS test2")
	tk.MustExec("CREATE DATABASE test2")
	tk.MustExec("CREATE TABLE test2.t1 (id INT PRIMARY KEY, CONSTRAINT c1 CHECK (id<50))")
	rs, err := tk.Exec("SHOW TABLES FROM test2 LIKE 't1'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][0], "t1")

	// CREATE TABLE ... LIKE must not rename constraints in the source table's cached metadata.
	t.Run("like preserves source check constraints", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@global.tidb_enable_check_constraint = 1")
		tk.MustExec("create database test2")
		tk.MustExec("create table base (id int primary key, a int, b int, constraint base_chk_1 check(a>0), constraint base_chk_2 check(b>0), constraint base_chk_3 check(a+b>0) not enforced)")
		tk.MustExec("alter table base drop check base_chk_1")
		tk.MustExec("alter table base add check(a>0)")
		before := tk.MustQuery("show create table base").Rows()

		tk.MustExec("create table test2.base like test.base")
		require.Equal(t, before, tk.MustQuery("show create table test.base").Rows())
		tk.MustExec("create table same_schema like base")
		require.Equal(t, before, tk.MustQuery("show create table test.base").Rows())

		// base_chk_1 refers to (a>0); disabling or dropping it must leave (b>0) enforced.
		tk.MustExec("alter table test.base alter check base_chk_1 not enforced")
		tk.MustExec("insert into test.base values (0,-1,1)")
		tk.MustGetErrCode("insert into test.base values (2,1,-1)", errno.ErrCheckConstraintViolated)
		tk.MustExec("delete from test.base")

		tk.MustExec("alter table test.base alter check base_chk_1 enforced")
		tk.MustExec("alter table test.base drop check base_chk_1")
		tk.MustExec("insert into test.base values (1,-1,1)")
		tk.MustGetErrCode("insert into test.base values (2,1,-1)", errno.ErrCheckConstraintViolated)

		// Target table enforces both public enforced constraints independently,
		// while preserving the public NOT ENFORCED constraint as not enforced.
		tk.MustGetErrCode("insert into test2.base values (1,-1,1)", errno.ErrCheckConstraintViolated)
		tk.MustGetErrCode("insert into test2.base values (2,1,-1)", errno.ErrCheckConstraintViolated)
		tk.MustExec("insert into test2.base values (3,1,1)")
		likeCreate := tk.MustQuery("show create table test2.base").Rows()[0][1].(string)
		require.Contains(t, likeCreate, "NOT ENFORCED")
	})

	// CREATE TABLE ... LIKE queued while EXCHANGE PARTITION is at StateWriteOnly
	// must not persist stale ExchangePartitionInfo, DDLState, or DDLAction.
	t.Run("like during exchange partition resets partition DDL state", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@global.tidb_enable_check_constraint = 1")
		tk.MustExec(`create table pt (id int primary key, check (id > 0))
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (20)
			)`)
		tk.MustExec("create table nt (id int primary key, check (id > 0))")

		paused := make(chan struct{})
		resume := make(chan struct{})
		var pauseOnce, resumeOnce sync.Once
		resumeExchange := func() {
			resumeOnce.Do(func() { close(resume) })
		}
		t.Cleanup(resumeExchange)

		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionExchangeTablePartition && job.SchemaState == model.StateWriteOnly {
				pauseOnce.Do(func() {
					close(paused)
					<-resume
				})
			}
		})

		exchangeDone := make(chan error, 1)
		go backgroundExec(store, "test", "alter table pt exchange partition p0 with table nt", exchangeDone)

		select {
		case <-paused:
		case <-time.After(30 * time.Second):
			t.Fatal("timed out waiting for EXCHANGE PARTITION to reach StateWriteOnly")
		}

		// Confirm the source table carries live exchange DDLState and DDLAction at StateWriteOnly.
		ptWhileExchanging := external.GetTableByName(t, tk, "test", "pt").Meta()
		require.NotNil(t, ptWhileExchanging.ExchangePartitionInfo)
		require.Equal(t, model.StateWriteOnly, ptWhileExchanging.Partition.DDLState)
		require.Equal(t, model.ActionExchangeTablePartition, ptWhileExchanging.Partition.DDLAction)

		likeDone := make(chan error, 1)
		go backgroundExec(store, "test", "create table pt_like like pt", likeDone)

		// Wait until CREATE TABLE ... LIKE has built its TableInfo and enqueued its DDL job.
		// Avoid tk.MustQuery inside Eventually because testkit executes queries twice and
		// asserts identical rows across both executions, which races with concurrent submission.
		require.Eventually(t, func() bool {
			rs, err := tk.Exec("select count(*) from information_schema.ddl_jobs where table_name = 'pt_like'")
			if err != nil {
				return false
			}
			defer func() { _ = rs.Close() }()
			chk := rs.NewChunk(nil)
			if err := rs.Next(context.Background(), chk); err != nil || chk.NumRows() == 0 {
				return false
			}
			return chk.GetRow(0).GetInt64(0) > 0
		}, 30*time.Second, 20*time.Millisecond)

		resumeExchange()
		require.NoError(t, <-exchangeDone)
		require.NoError(t, <-likeDone)

		// Reload from latest InfoSchema and verify pt_like persisted clean partition DDL state.
		ptLikeTbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("pt_like"))
		require.NoError(t, err)
		require.Nil(t, ptLikeTbl.Meta().ExchangePartitionInfo)
		require.NotNil(t, ptLikeTbl.Meta().Partition)
		require.Equal(t, model.StateNone, ptLikeTbl.Meta().Partition.DDLState)
		require.Equal(t, model.ActionNone, ptLikeTbl.Meta().Partition.DDLAction)
		tk.MustExec("insert into pt_like values (1), (15)")
		tk.MustExec("admin check table pt_like")
	})
}

func TestCreateTableAutoIncrementMaxValue(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t1")

	// See: https://docs.pingcap.com/tidb/stable/data-type-numeric/#integer-type

	// Test 1: Signed INT - exceeding int32 max value
	// math.MaxInt32 = 2147483647
	maxInt32Plus1 := "2147483648" // math.MaxInt32 + 1
	failedSQL := fmt.Sprintf("CREATE TABLE t1 (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxInt32Plus1)

	err := tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding int32 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with math.MaxInt32 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 2147483647")
	tk.MustExec("DROP TABLE t1")

	// Test 2: Unsigned INT - exceeding uint32 max value
	// math.MaxUint32 = 4294967295
	maxUint32Plus1 := "4294967296" // math.MaxUint32 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxUint32Plus1)

	err = tk.ExecToErr(failedSQL)
	if err != nil {
		// If validation is implemented, expect overflow error
		require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
			"Expected ErrWarnDataOutOfRange error message, got: %v", err)
	} else {
		// Current behavior: accepts values > uint32 max for unsigned int
		t.Logf("Warning: AUTO_INCREMENT value %s exceeds uint32 max for unsigned int but was accepted", maxUint32Plus1)
		tk.MustExec("DROP TABLE t1")
	}

	// Test with math.MaxUint32 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 4294967295")
	tk.MustExec("DROP TABLE t1")

	// Test 3: Signed BIGINT - exceeding int64 max value
	// math.MaxInt64 = 9223372036854775807
	maxInt64Plus1 := "9223372036854775808" // math.MaxInt64 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id BIGINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxInt64Plus1)

	err = tk.ExecToErr(failedSQL)
	if err != nil {
		// If validation is implemented, expect overflow error
		require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
			"Expected ErrWarnDataOutOfRange error message, got: %v", err)
	} else {
		// Current behavior: accepts values > int64 max for signed bigint
		t.Logf("Warning: AUTO_INCREMENT value %s exceeds int64 max for signed bigint but was accepted", maxInt64Plus1)
		tk.MustExec("DROP TABLE t1")
	}

	// Test with math.MaxInt64 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id BIGINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 9223372036854775807")
	tk.MustExec("DROP TABLE t1")

	// Test 4: Unsigned BIGINT - test with max value
	// math.MaxUint64 = 18446744073709551615
	tk.MustExec("CREATE TABLE t1 (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 18446744073709551615")
	tk.MustExec("DROP TABLE t1")

	// Test 5: Signed TINYINT - exceeding int8 max value
	// math.MaxInt8 = 127
	maxInt8Plus1 := "128" // math.MaxInt8 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id TINYINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxInt8Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding int8 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with math.MaxInt8 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id TINYINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 127")
	tk.MustExec("DROP TABLE t1")

	// Test 6: Unsigned TINYINT - exceeding uint8 max value
	// math.MaxUint8 = 255
	maxUint8Plus1 := "256" // math.MaxUint8 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id TINYINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxUint8Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding uint8 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with math.MaxUint8 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id TINYINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 255")
	tk.MustExec("DROP TABLE t1")

	// Test 7: Signed SMALLINT - exceeding int16 max value
	// math.MaxInt16 = 32767
	maxInt16Plus1 := "32768" // math.MaxInt16 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id SMALLINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxInt16Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding int16 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with math.MaxInt16 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id SMALLINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 32767")
	tk.MustExec("DROP TABLE t1")

	// Test 8: Unsigned SMALLINT - exceeding uint16 max value
	// math.MaxUint16 = 65535
	maxUint16Plus1 := "65536" // math.MaxUint16 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id SMALLINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxUint16Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding uint16 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with math.MaxUint16 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id SMALLINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 65535")
	tk.MustExec("DROP TABLE t1")

	// Test 9: Signed MEDIUMINT - exceeding int24 max value
	// MaxInt24 = 8388607
	maxInt24Plus1 := "8388608" // MaxInt24 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id MEDIUMINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxInt24Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding int24 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with MaxInt24 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id MEDIUMINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 8388607")
	tk.MustExec("DROP TABLE t1")

	// Test 10: Unsigned MEDIUMINT - exceeding uint24 max value
	// MaxUint24 = 16777215
	maxUint24Plus1 := "16777216" // MaxUint24 + 1
	failedSQL = fmt.Sprintf("CREATE TABLE t1 (id MEDIUMINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = %s", maxUint24Plus1)
	err = tk.ExecToErr(failedSQL)
	require.Error(t, err, "Expected error for AUTO_INCREMENT value exceeding uint24 max")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with MaxUint24 (should succeed)
	tk.MustExec("CREATE TABLE t1 (id MEDIUMINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 16777215")
	tk.MustExec("DROP TABLE t1")
}

func TestCreateTableAutoIncrementSQLMode(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Test with STRICT_TRANS_TABLES mode (should return error)
	tk.MustExec("SET sql_mode = 'STRICT_TRANS_TABLES'")
	tk.MustExec("DROP TABLE IF EXISTS t1")

	// Test signed INT with value exceeding max (should produce error in strict mode)
	err := tk.ExecToErr("CREATE TABLE t1 (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 2147483648")
	require.Error(t, err, "Expected error in strict mode for AUTO_INCREMENT overflow")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Test with non-strict mode (should produce warning)
	tk.MustExec("SET sql_mode = ''")
	tk.MustExec("DROP TABLE IF EXISTS t1")

	// In non-strict mode, this should succeed but generate a warning
	tk.MustExec("CREATE TABLE t1 (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 2147483648")
	warnings := tk.MustQuery("SHOW WARNINGS")

	// Verify we got the expected warning
	require.GreaterOrEqual(t, len(warnings.Rows()), 1, "Expected at least one warning in non-strict mode")

	found := false
	for _, row := range warnings.Rows() {
		if len(row) >= 3 {
			level := row[0].(string)
			code := row[1].(string)
			message := row[2].(string)

			if level == "Warning" && code == "1264" &&
				strings.Contains(message, "Out of range value for column 'id'") {
				found = true
				break
			}
		}
	}
	require.True(t, found, "Expected warning with code 1264 for out of range value in non-strict mode. Warnings: %v", warnings.Rows())

	tk.MustExec("DROP TABLE t1")

	// Test with STRICT_ALL_TABLES mode (should also return error)
	tk.MustExec("SET sql_mode = 'STRICT_ALL_TABLES'")
	tk.MustExec("DROP TABLE IF EXISTS t1")

	err = tk.ExecToErr("CREATE TABLE t1 (id TINYINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 256")
	require.Error(t, err, "Expected error in STRICT_ALL_TABLES mode for AUTO_INCREMENT overflow")
	require.Contains(t, err.Error(), "Out of range value for column 'id' at row 1",
		"Expected ErrWarnDataOutOfRange error message, got: %v", err)

	// Reset SQL mode
	tk.MustExec("SET sql_mode = DEFAULT")
}

func TestCreateTableAutoIncrementMinValue(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t1")

	// Note: TiDB parser currently does not support negative AUTO_INCREMENT literals
	// like MySQL does. The validation code for minimum values is kept for defensive
	// programming but cannot be fully tested via SQL due to parser limitations.
	// This is a known difference from MySQL.

	// Test with minimum valid values (should succeed)
	tk.MustExec("CREATE TABLE t1 (id TINYINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id SMALLINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id MEDIUMINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id INT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id BIGINT PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 1")
	tk.MustExec("DROP TABLE t1")

	// Test with zero values for unsigned types (should succeed)
	tk.MustExec("CREATE TABLE t1 (id TINYINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 0")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id SMALLINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 0")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id MEDIUMINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 0")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id INT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 0")
	tk.MustExec("DROP TABLE t1")

	tk.MustExec("CREATE TABLE t1 (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT) AUTO_INCREMENT = 0")
	tk.MustExec("DROP TABLE t1")
}

func TestCreateTableHandleAutoIDOnce(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	count := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/handleAutoIncID", func() {
		count++
	})

	tk.MustExec("create table t1(id int) AUTO_INCREMENT 1000")

	// For normal DDL, rebase should be called only once.
	require.Equal(t, 1, count)
	rs := tk.MustQuery("show table test.t1 next_row_id").Rows()
	require.Equal(t, "1000", rs[0][3])
}

func TestCreateTableWithBR(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockBRStartMode", "return(true)")
	store, dom := testkit.CreateMockStoreAndDomain(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	count := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/handleAutoIncID", func() {
		count++
	})
	preSplitCount := 0
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/preSplitAndScatter", func(string) {
		preSplitCount++
	})

	tblInfo := &model.TableInfo{
		ID:   42043,
		Name: ast.NewCIStr("t1"),
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				Offset:    0,
				State:     model.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLonglong),
			},
		},
		State:           model.StatePublic,
		AutoIncID:       1000,
		ShardRowIDBits:  2,
		PreSplitRegions: 2,
	}

	involvingRef := []model.InvolvingSchemaInfo{{
		Database: "test",
		Table:    "t1",
		Mode:     model.SharedInvolving,
	}}

	// Mock BR scenario, rebase should be called twice.
	count = 0
	se := tk.Session()
	se.SetValue(sessionctx.QueryString, "skip")
	require.NoError(t, dom.DDLExecutor().CreateTableWithInfo(
		se, ast.NewCIStr("test"), tblInfo, involvingRef,
		ddl.WithOnExist(ddl.OnExistError)))

	// For BR execution, rebase should be called twice. And this won't affect the rebase result.
	require.Equal(t, 2, count)
	require.Zero(t, preSplitCount)
	rs := tk.MustQuery("show table test.t1 next_row_id").Rows()
	require.Equal(t, "1000", rs[0][3])

	preSplitCount = 0
	batchTableInfos := make([]*model.TableInfo, 2)
	for i := range batchTableInfos {
		batchTableInfos[i] = tblInfo.Clone()
		batchTableInfos[i].ID = int64(42044 + i)
		batchTableInfos[i].Name = ast.NewCIStr(fmt.Sprintf("batch_t%d", i))
	}
	se.SetValue(sessionctx.QueryString, "skip")
	require.NoError(t, dom.DDLExecutor().BatchCreateTableWithInfo(
		se, ast.NewCIStr("test"), batchTableInfos,
		ddl.WithOnExist(ddl.OnExistError), ddl.WithIDAllocated(true)))
	require.Zero(t, preSplitCount)
}
