// Copyright 2016 PingCAP, Inc.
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func testCreateForeignKey(t *testing.T, d ddl.ExecutorForTest, ctx sessionctx.Context, dbInfo *model.DBInfo, tblInfo *model.TableInfo, fkName string, keys []string, refTable string, refKeys []string, onDelete ast.ReferOptionType, onUpdate ast.ReferOptionType) *model.Job {
	FKName := ast.NewCIStr(fkName)
	Keys := make([]ast.CIStr, len(keys))
	for i, key := range keys {
		Keys[i] = ast.NewCIStr(key)
	}

	RefTable := ast.NewCIStr(refTable)
	RefKeys := make([]ast.CIStr, len(refKeys))
	for i, key := range refKeys {
		RefKeys[i] = ast.NewCIStr(key)
	}

	fkInfo := &model.FKInfo{
		Name:     FKName,
		RefTable: RefTable,
		RefCols:  RefKeys,
		Cols:     Keys,
		OnDelete: int(onDelete),
		OnUpdate: int(onUpdate),
		State:    model.StateNone,
	}

	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableID:    tblInfo.ID,
		TableName:  tblInfo.Name.L,
		Type:       model.ActionAddForeignKey,
		BinlogInfo: &model.HistoryInfo{},
	}
	err := sessiontxn.NewTxn(context.Background(), ctx)
	require.NoError(t, err)
	ctx.SetValue(sessionctx.QueryString, "skip")

	args := &model.AddForeignKeyArgs{FkInfo: fkInfo}
	err = d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.NoError(t, err)
	return job
}

func testDropForeignKey(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo, tblInfo *model.TableInfo, foreignKeyName string) *model.Job {
	job := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableID:    tblInfo.ID,
		TableName:  tblInfo.Name.L,
		Type:       model.ActionDropForeignKey,
		BinlogInfo: &model.HistoryInfo{},
	}
	ctx.SetValue(sessionctx.QueryString, "skip")
	args := &model.DropForeignKeyArgs{FkName: ast.NewCIStr(foreignKeyName)}
	err := d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.NoError(t, err)
	checkJobWithHistory(t, ctx, job.ID, nil, tblInfo)
	return job
}

func getForeignKey(t table.Table, name string) *model.FKInfo {
	for _, fk := range t.Meta().ForeignKeys {
		// only public foreign key can be read.
		if fk.State != model.StatePublic {
			continue
		}
		if fk.Name.L == strings.ToLower(name) {
			return fk
		}
	}
	return nil
}

func TestForeignKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	dbInfo, err := testSchemaInfo(store, "test_foreign")
	require.NoError(t, err)
	de := dom.DDLExecutor().(ddl.ExecutorForTest)
	testCreateSchema(t, testkit.NewTestKit(t, store).Session(), de, dbInfo)
	tblInfo, err := testTableInfo(store, "t", 3)
	require.NoError(t, err)
	tblInfo.Indices = append(tblInfo.Indices, &model.IndexInfo{
		ID:    1,
		Name:  ast.NewCIStr("idx_fk"),
		Table: ast.NewCIStr("t"),
		Columns: []*model.IndexColumn{{
			Name:   ast.NewCIStr("c1"),
			Offset: 0,
			Length: types.UnspecifiedLength,
		}},
		State: model.StatePublic,
	})
	testCreateTable(t, testkit.NewTestKit(t, store).Session(), de, dbInfo, tblInfo)

	// fix data race
	var mu sync.Mutex
	checkOK := false
	var hookErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.State != model.JobStateDone {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		var t table.Table
		t, err = testGetTableWithError(dom, dbInfo.ID, tblInfo.ID)
		if err != nil {
			hookErr = errors.Trace(err)
			return
		}
		fk := getForeignKey(t, "c1_fk")
		if fk == nil {
			hookErr = errors.New("foreign key not exists")
			return
		}
		checkOK = true
	})

	ctx := testkit.NewTestKit(t, store).Session()
	job := testCreateForeignKey(t, de, ctx, dbInfo, tblInfo, "c1_fk", []string{"c1"}, "t2", []string{"c1"}, ast.ReferOptionCascade, ast.ReferOptionSetNull)
	testCheckJobDone(t, store, job.ID, true)
	require.NoError(t, err)
	mu.Lock()
	hErr := hookErr
	ok := checkOK
	mu.Unlock()
	require.NoError(t, hErr)
	require.True(t, ok)
	checkJobWithHistory(t, ctx, job.ID, nil, tblInfo)

	mu.Lock()
	checkOK = false
	mu.Unlock()
	// fix data race pr/#9491
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.State != model.JobStateDone {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		var t table.Table
		t, err = testGetTableWithError(dom, dbInfo.ID, tblInfo.ID)
		if err != nil {
			hookErr = errors.Trace(err)
			return
		}
		fk := getForeignKey(t, "c1_fk")
		if fk != nil {
			hookErr = errors.New("foreign key has not been dropped")
			return
		}
		checkOK = true
	})

	job = testDropForeignKey(t, ctx, de, dbInfo, tblInfo, "c1_fk")
	testCheckJobDone(t, store, job.ID, false)
	mu.Lock()
	hErr = hookErr
	ok = checkOK
	mu.Unlock()
	require.NoError(t, hErr)
	require.True(t, ok)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")

	tk := testkit.NewTestKit(t, store)
	jobID := testDropTable(tk, t, dbInfo.Name.L, tblInfo.Name.L, dom)
	testCheckJobDone(t, store, jobID, false)

	require.NoError(t, err)
}

func TestTruncateOrDropTableWithForeignKeyReferred2(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk2.MustExec("set @@foreign_key_checks=1;")
	tk2.MustExec("use test")

	tk.MustExec("create table t1 (id int key, a int);")

	var wg sync.WaitGroup
	var truncateErr, dropErr error
	testTruncate := true
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState != model.StateNone {
			return
		}
		if job.Type != model.ActionCreateTable {
			return
		}
		wg.Add(1)
		if testTruncate {
			go func() {
				defer wg.Done()
				truncateErr = tk2.ExecToErr("truncate table t1")
			}()
		} else {
			go func() {
				defer wg.Done()
				dropErr = tk2.ExecToErr("drop table t1")
			}()
		}
		// make sure tk2's ddl job already put into ddl job queue.
		time.Sleep(time.Millisecond * 100)
	})

	tk.MustExec("create table t2 (a int, b int, foreign key fk(b) references t1(id));")
	wg.Wait()
	require.Error(t, truncateErr)
	require.Equal(t, "[ddl:1701]Cannot truncate a table referenced in a foreign key constraint (`test`.`t2` CONSTRAINT `fk`)", truncateErr.Error())

	tk.MustExec("drop table t2")
	testTruncate = false
	tk.MustExec("create table t2 (a int, b int, foreign key fk(b) references t1(id));")
	wg.Wait()
	require.Error(t, dropErr)
	require.Equal(t, "[ddl:3730]Cannot drop table 't1' referenced by a foreign key constraint 'fk' on table 't2'.", dropErr.Error())
}

func TestDropIndexNeededInForeignKey2(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk2.MustExec("set @@foreign_key_checks=1;")
	tk2.MustExec("use test")
	tk.MustExec("create table t1 (id int key, b int)")
	tk.MustExec("create table t2 (a int, b int, index idx1 (b),index idx2 (b), foreign key (b) references t1(id));")

	var wg sync.WaitGroup
	var dropErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState != model.StatePublic || job.Type != model.ActionDropIndex {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			dropErr = tk2.ExecToErr("alter table t2 drop index idx2")
		}()
		// make sure tk2's ddl job already put into ddl job queue.
		time.Sleep(time.Millisecond * 100)
	})

	tk.MustExec("alter table t2 drop index idx1")
	wg.Wait()
	require.Error(t, dropErr)
	require.Equal(t, "[ddl:1553]Cannot drop index 'idx2': needed in a foreign key constraint", dropErr.Error())
}

func TestDropDatabaseWithForeignKeyReferred2(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk2.MustExec("set @@foreign_key_checks=1;")
	tk2.MustExec("use test")
	tk.MustExec("create table t1 (id int key, b int, index(b));")
	tk.MustExec("create table t2 (id int key, b int, foreign key fk_b(b) references t1(id));")
	tk.MustExec("create database test2")
	var wg sync.WaitGroup
	var dropErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState != model.StateNone {
			return
		}
		if job.Type != model.ActionCreateTable {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			dropErr = tk2.ExecToErr("drop database test")
		}()
		// make sure tk2's ddl job already put into ddl job queue.
		time.Sleep(time.Millisecond * 100)
	})

	tk.MustExec("create table test2.t3 (id int key, b int, foreign key fk_b(b) references test.t2(id));")
	wg.Wait()
	require.Error(t, dropErr)
	require.Equal(t, "[ddl:3730]Cannot drop table 't2' referenced by a foreign key constraint 'fk_b' on table 't3'.", dropErr.Error())
	tk.MustExec("drop table test2.t3")
	tk.MustExec("drop database test")
}

func TestAddForeignKey2(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("create table t1 (id int key, b int, index(b));")
	tk.MustExec("create table t2 (id int key, b int, index(b));")
	var wg sync.WaitGroup
	var addErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.SchemaState != model.StatePublic || job.Type != model.ActionDropIndex {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			addErr = tk2.ExecToErr("alter table t2 add foreign key (b) references t1(id);")
		}()
		// make sure tk2's ddl job already put into ddl job queue.
		time.Sleep(time.Millisecond * 100)
	})

	tk.MustExec("alter table t2 drop index b")
	wg.Wait()
	require.Error(t, addErr)
	require.Equal(t, "[ddl:-1]Failed to add the foreign key constraint. Missing index for 'fk_1' foreign key columns in the table 't2'", addErr.Error())
}

func TestAddForeignKey3(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("create table t1 (id int key, b int, index(b));")
	tk.MustExec("create table t2 (id int, b int, index(id), index(b));")
	tk.MustExec("insert into t1 values (1, 1), (2, 2), (3, 3)")
	tk.MustExec("insert into t2 values (1, 1), (2, 2), (3, 3)")

	var insertErrs []error
	var deleteErrs []error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionAddForeignKey {
			return
		}
		if job.SchemaState == model.StateWriteOnly || job.SchemaState == model.StateWriteReorganization {
			err := tk2.ExecToErr("insert into t2 values (10, 10)")
			insertErrs = append(insertErrs, err)
			err = tk2.ExecToErr("delete from t1 where id = 1")
			deleteErrs = append(deleteErrs, err)
		}
	})

	tk.MustExec("alter table t2 add foreign key (id) references t1(id) on delete cascade")
	require.Equal(t, 2, len(insertErrs))
	for _, err := range insertErrs {
		require.Error(t, err)
		require.Equal(t, "[planner:1452]Cannot add or update a child row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk_1` FOREIGN KEY (`id`) REFERENCES `t1` (`id`) ON DELETE CASCADE)", err.Error())
	}
	for _, err := range deleteErrs {
		require.Error(t, err)
		require.Equal(t, "[planner:1451]Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk_1` FOREIGN KEY (`id`) REFERENCES `t1` (`id`) ON DELETE CASCADE)", err.Error())
	}
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1 1", "2 2", "3 3"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 1", "2 2", "3 3"))
}

func TestForeignKeyInWriteOnlyMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tkDDL := testkit.NewTestKit(t, store)
	tkDDL.MustExec("use test")
	tkDDL.MustExec("create table parent (id int key)")
	tkDDL.MustExec("insert into parent values(1)")

	var notExistErrs []error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionCreateTable && job.TableName == "child" {
			if job.SchemaState == model.StateDeleteOnly {
				// tk with the latest schema will insert data into child
				_, err := tk.Exec("insert into child values (1, 1)")
				notExistErrs = append(notExistErrs, err)
				_, err = tk.Exec("update child set id = 2 where id = 1")
				notExistErrs = append(notExistErrs, err)
				_, err = tk.Exec("delete from child where id = 1")
				notExistErrs = append(notExistErrs, err)
				_, err = tk.Exec("delete child from child inner join parent where child.pid = parent.id")
				notExistErrs = append(notExistErrs, err)
				_, err = tk.Exec("delete parent from child inner join parent where child.pid = parent.id")
				notExistErrs = append(notExistErrs, err)
			}
		}
	})
	tkDDL.MustExec("create table child (id int, pid int, index idx_pid(pid), foreign key (pid) references parent(id) on delete cascade);")

	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

	for _, err := range notExistErrs {
		require.Error(t, err)
		require.Contains(t, err.Error(), "Table 'test.child' doesn't exist")
	}
}

func TestFix59705(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("set foreign_key_checks=off;")
	tk.MustExec("create table child (id int,pid_test int,foreign key (pid_test) references parent(pid));")
	tk.MustGetErrMsg("alter table child change column pid_test pid varchar(10);", "[schema:1146]Table 'test.parent' doesn't exist")
	tk.MustExec("create table parent(pid int primary key);")
	tk.MustGetErrMsg("alter table child change column pid_test pid varchar(10);", "[ddl:3780]Referencing column 'pid' and referenced column 'pid' in foreign key constraint 'fk_1' are incompatible.")
	tk.MustQuery("select * from information_schema.key_column_usage;")
	tk.MustExec("alter table child change column pid_test pid int")
	tk.MustQuery("select * from information_schema.key_column_usage;")
	tk.MustQuery("show create table child").Check(testkit.Rows("child CREATE TABLE `child` (\n  `id` int(11) DEFAULT NULL,\n  `pid` int(11) DEFAULT NULL,\n  KEY `fk_1` (`pid`),\n  CONSTRAINT `fk_1` FOREIGN KEY (`pid`) REFERENCES `parent` (`pid`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestForeignKeyDDLBoundaries(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	newSession := func(t *testing.T) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		t.Cleanup(func() { tk.MustExec("drop table if exists c2, c, tmp, p") })
		return tk
	}

	tableInfo := func(t *testing.T, table string) *model.TableInfo {
		t.Helper()
		return getClonedTableInfoFromDomain(t, "test", table, dom)
	}
	t.Run("ConcurrentCrossDatabaseRename", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		other := testkit.NewTestKit(t, store)
		for _, db := range []string{"repro_r0", "repro_r1", "repro_r2"} {
			tk.MustExec("create database " + db)
			t.Cleanup(func() { tk.MustExec("drop database " + db) })
		}
		tk.MustExec("create table repro_r0.p(id int primary key)")
		tk.MustExec("create table repro_r0.c(pid int, constraint fk foreign key(pid) references repro_r0.p(id))")
		tk.MustExec("insert into repro_r0.p values (1)")
		tk.MustExec("insert into repro_r0.c values (1)")

		start := make(chan struct{})
		done := make(chan error, 2)
		rename := func(session *testkit.TestKit, from, to string) {
			<-start
			_, err := session.Exec("rename table " + from + " to " + to)
			if err == nil {
				_, err = session.Exec("rename table " + to + " to " + from)
			}
			done <- err
		}
		go rename(tk, "repro_r0.p", "repro_r1.p")
		go rename(other, "repro_r0.c", "repro_r2.c")
		close(start)
		first, second := <-done, <-done
		require.NoError(t, first)
		require.NoError(t, second)

		create := tk.MustQuery("show create table repro_r0.c").Rows()[0][1]
		require.Contains(t, create, "CONSTRAINT `fk` FOREIGN KEY (`pid`) REFERENCES `p` (`id`)")
		tk.MustQuery("select unique_constraint_schema, referenced_table_name from information_schema.referential_constraints " +
			"where constraint_schema = 'repro_r0' and table_name = 'c' and constraint_name = 'fk'").Check(testkit.Rows("repro_r0 p"))
		tk.MustGetErrCode("insert into repro_r0.c values (2)", mysql.ErrNoReferencedRow2)
		tk.MustGetErrCode("delete from repro_r0.p where id = 1", mysql.ErrRowIsReferenced2)
	})

	const beforeStep = "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep"
	checkRetry := func(t *testing.T, target, evict string, run func()) {
		t.Helper()
		ok, v2 := infoschema.IsV2(dom.InfoSchema())
		require.True(t, ok)
		var injected, retried atomic.Bool
		testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
			if job.TableName != target && job.Type != model.ActionCreateTables {
				return
			}
			if injected.CompareAndSwap(false, true) {
				v2.EvictTable(ast.NewCIStr("test"), ast.NewCIStr(evict))
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError", "1*return(true)")
			} else if job.Error != nil && strings.Contains(job.Error.Error(), "mockLoadTableInfoError") {
				retried.Store(true)
			}
		})
		run()
		require.True(t, retried.Load())
	}
	t.Run("ModifyColumnLookupRetry", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(a varchar(10) primary key)")
		tk.MustExec("create table c(a varchar(10), foreign key(a) references p(a))")
		checkRetry(t, "c", "p", func() { tk.MustExec("alter table c modify column a varchar(20)") })
		tk.MustQuery("select character_maximum_length from information_schema.columns " +
			"where table_schema='test' and table_name='c' and column_name='a'").Check(testkit.Rows("20"))
	})

	t.Run("ModifyColumnReorgRollback", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(d decimal(10,2), key(d))")
		tk.MustExec("create table c(d decimal(10,2), key(d), " +
			"constraint fk foreign key(d) references p(d))")
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")

		control := testkit.NewTestKit(t, store)
		var jobID atomic.Int64
		var restored atomic.Bool
		testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
			if job.Type == model.ActionModifyColumn &&
				job.SchemaState == model.StateWriteReorganization &&
				jobID.CompareAndSwap(0, job.ID) {
				control.MustExec("set global tidb_enable_foreign_key=1")
			}
		})
		const afterRollback = "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint"
		testfailpoint.EnableCall(t, afterRollback, func(job *model.Job) {
			if job.ID == jobID.Load() && job.SchemaState == model.StateWriteReorganization &&
				job.State == model.JobStateCancelling {
				restored.Store(true)
			}
		})
		tk.MustGetDBError("alter table c modify column d decimal(12,3)",
			dbterror.ErrForeignKeyColumnCannotChange)
		require.True(t, restored.Load())
		historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
		require.NoError(t, err)
		require.NotNil(t, historyJob)
		require.Equal(t, model.JobStateRollbackDone, historyJob.State)

		tbl := tableInfo(t, "c")
		require.Len(t, tbl.Columns, 1)
		col := tbl.Columns[0]
		require.Equal(t, "d", col.Name.L)
		require.Equal(t, mysql.TypeNewDecimal, col.GetType())
		require.Equal(t, 10, col.GetFlen())
		require.Equal(t, 2, col.GetDecimal())
		require.Len(t, tbl.Indices, 1)
		require.Equal(t, "d", tbl.Indices[0].Name.L)
	})

	for _, mode := range []string{"fallback=true", "fallback=false", "MSC"} {
		t.Run("Precheck rollback/"+mode, func(t *testing.T) {
			fallback := mode == "fallback=true"
			tk := newSession(t)
			tk.MustExec("create table p(id int,key(id))")
			tk.MustExec("create table c(pid int, v varchar(10) collate utf8mb4_bin, key(pid),key(v),foreign key(pid) references p(id))")
			value := "x"
			if fallback {
				value = "x "
			}
			tk.MustExec("insert into c values(null,?)", value)
			var sawFlag, injected, precheck, indexReorg atomic.Bool
			var id atomic.Int64
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", func(tp model.ModifyColumnType) {
				if tp == model.ModifyTypePrecheck {
					precheck.Store(true)
				}
				if tp == model.ModifyTypeIndexReorg {
					indexReorg.Store(true)
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeValidateTableFKTransition", func(job *model.Job, tbl *model.TableInfo) {
				if job.Type != model.ActionModifyColumn || job.SchemaState != model.StateNone || job.IsRollingback() {
					return
				}
				old, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetTable(job.SchemaID, tbl.ID)
				if err != nil || !mysql.HasPreventNullInsertFlag(old.Columns[1].GetFlag()) {
					return
				}
				sawFlag.Store(true)
				// Simulate loss of the FK index at publication, after the precheck step committed.
				if mysql.HasPreventNullInsertFlag(tbl.Columns[1].GetFlag()) == fallback {
					return
				}
				id.Store(job.ID)
				injected.Store(true)
				tbl.Indices[0].State = model.StateDeleteOnly
			})
			sql := "alter table c modify column v char(10) collate utf8mb4_bin not null"
			if mode == "MSC" {
				sql += ", add column extra int"
			}
			tk.MustGetErrCode(sql, 1553)
			require.True(t, precheck.Load())
			require.True(t, sawFlag.Load())
			require.True(t, injected.Load())
			require.Equal(t, !fallback, indexReorg.Load())
			history, err := ddl.GetHistoryJobByID(tk.Session(), id.Load())
			require.NoError(t, err)
			require.Equal(t, model.JobStateRollbackDone, history.State)
			tbl, ok := dom.InfoSchema().TableInfoByID(history.TableID)
			require.True(t, ok)
			require.False(t, mysql.HasPreventNullInsertFlag(tbl.Columns[1].GetFlag()))
			require.Nil(t, tbl.Columns[1].ChangingFieldType)
			tk.MustExec("insert into c (v) values(null)")
		})
	}
	createSetNullPair := func(tk *testkit.TestKit) {
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int, pid int, key(pid), constraint fk foreign key(pid) references p(id) on delete set null)")
	}
	t.Run("ExistingParent", func(t *testing.T) {
		tk := newSession(t)
		createSetNullPair(tk)
		tk.MustExec("create table if not exists p (x int)")
		tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.p' already exists"))
		tk.MustGetDBError("create table p (x int)", infoschema.ErrTableExists)
		tk.MustGetDBError("create view p as select 1", infoschema.ErrTableExists)
		if kerneltype.IsClassic() {
			tk.MustExec("set global tidb_enable_foreign_key=0")
			defer tk.MustExec("set global tidb_enable_foreign_key=1")
			tk.MustExec("create table if not exists p (x int) partition by hash(x) partitions 2")
		}
		tk.MustQuery("select id from p").Check(testkit.Rows())
	})
	t.Run("ModifyColumnStateNoneRollback", func(t *testing.T) {
		tk := newSession(t)
		createSetNullPair(tk)
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")

		control := testkit.NewTestKit(t, store)
		var steps atomic.Int32
		var sawFlag atomic.Bool
		testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
			if job.Type != model.ActionModifyColumn || job.SchemaState != model.StateNone ||
				steps.Add(1) != 2 {
				return
			}
			tbl, err := dom.InfoSchema().TableByName(
				context.Background(), ast.NewCIStr("test"), ast.NewCIStr("c"))
			if err == nil {
				sawFlag.Store(mysql.HasPreventNullInsertFlag(tbl.Meta().Columns[1].GetFlag()))
			}
			control.MustExec("set global tidb_enable_foreign_key=1")
		})
		tk.MustGetErrCode("alter table c modify column pid int not null", 1830)
		require.True(t, sawFlag.Load())
		tk.MustExec("insert into c values (1, null)")
	})

	t.Run("AddTTLWithForeignKeyDisabled", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(id int primary key, t timestamp)")
		tk.MustExec("create table c(id int, pid int, " +
			"constraint fk foreign key(pid) references p(id))")
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")

		tk.MustGetDBError("alter table p ttl = `t` + interval 1 day",
			dbterror.ErrUnsupportedTTLReferencedByFK)
	})

	t.Run("AddPrimaryKeyWithSetNullForeignKey", func(t *testing.T) {
		tk := newSession(t)
		createSetNullPair(tk)
		tk.MustGetDBError("alter table c modify pid int not null", infoschema.ErrForeignKeyColumnNotNull)
		tk.MustGetErrCode("alter table c add primary key (pid)", 1830)
		tbl := tableInfo(t, "c")
		require.Len(t, tbl.Indices, 1)
		require.Equal(t, "pid", tbl.Indices[0].Name.L)
		tk.MustExec("insert into c values (1, null)")
	})

	createPair := func(tk *testkit.TestKit) {
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int primary key, pid int, foreign key(pid) references p(id))")
		tk.MustExec("insert into p values (1)")
		tk.MustExec("insert into c values (1,1)")
	}
	t.Run("DropForeignKeyDuplicateObjects", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(id int primary key)")
		tk.MustGetErrMsg("drop table p, p", "[schema:1051]Unknown table 'test.p'")
		for _, objects := range []string{"p, p, c", "p, c, c", "p, c, p, c", "P, p, C", "p, missing, p, c"} {
			createPair(tk)
			tk.MustExec("drop table if exists " + objects)
			tk.MustQuery("show tables where Tables_in_test in ('p','c')").Check(testkit.Rows())
		}
	})

	t.Run("ForeignKeyRenameCase", func(t *testing.T) {
		tk := newSession(t)
		createPair(tk)
		tk.MustGetErrCode("rename table p to P", 1050)
		tk.MustExec("rename table p to tmp, tmp to P")
		tk.MustQuery("select referenced_table_name from information_schema.key_column_usage " +
			"where table_schema='test' and table_name='c' and referenced_table_name is not null").
			Check(testkit.Rows("P"))
	})

	t.Run("ForeignKeyDropOrderBoundaries", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create database fk_other")
		defer tk.MustExec("drop database fk_other")
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table fk_other.p(id int primary key, pid int, foreign key(pid) references test.p(id))")
		tk.MustExec("drop table test.p, fk_other.p")
		tk.MustExec("create table self_ref(id int primary key, pid int, foreign key(pid) references self_ref(id))")
		tk.MustExec("drop table if exists self_ref,self_ref")
		createCycle := func() {
			tk.MustExec("create table a(id int primary key, pid int)")
			tk.MustExec("create table b(id int primary key, pid int, foreign key(pid) references a(id))")
			tk.MustExec("alter table a add foreign key(pid) references b(id)")
		}
		createCycle()
		tk.MustExec("create table unrelated(id int primary key)")
		const drop = "drop table if exists unrelated,a,a,b"
		require.ErrorContains(t, tk.ExecToErr(drop), "[ddl:3730]")
		const targets = "show tables where Tables_in_test in ('a', 'b', 'unrelated')"
		tk.MustQuery(targets).Sort().Check(testkit.Rows("a", "b", "unrelated"))
		tk.MustExec("set foreign_key_checks=0")
		tk.MustExec(drop)
		tk.MustQuery(targets).Check(testkit.Rows())

		tk.MustExec("set foreign_key_checks=1")
		createCycle()
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")
		tk.MustExec("drop table a,b")
		tk.MustQuery(targets).Check(testkit.Rows())
	})

	t.Run("ForeignKeyDropConcurrentRename", func(t *testing.T) {
		tk := newSession(t)
		other := testkit.NewTestKit(t, store)
		other.MustExec("use test")
		for _, sql := range []string{"drop table p,c", "drop table if exists p,c"} {
			for _, recreate := range []bool{false, true} {
				createPair(tk)
				var called atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterPlanForeignKeyDrop", func() {
					called.Store(true)
					other.MustExec("rename table c to c2")
					if recreate {
						other.MustExec("create table c(id int primary key)")
					}
				})
				err := tk.ExecToErr(sql)
				testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterPlanForeignKeyDrop")
				require.True(t, called.Load())
				require.Error(t, err, "%s recreate=%v", sql, recreate)
				tk.MustQuery("select * from p").Check(testkit.Rows("1"))
				tk.MustQuery("select * from c2").Check(testkit.Rows("1 1"))
				require.Error(t, tk.ExecToErr("insert into c2 values (2,999)"))
				tk.MustExec("drop table if exists c2,c,p")
			}
		}
	})

	t.Run("Cross-schema cascade", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create database moved")
		defer tk.MustExec("drop database moved")
		const parent = "create table p(id int primary key)"
		tk.MustExec(parent)
		tk.MustExec("create table c(id int primary key,pid int,foreign key(pid) references p(id) on delete cascade)")
		tk.MustExec("insert into p values(1)")
		tk.MustExec("insert into c values(1,1),(2,1)")
		tk.MustExec("rename table p to moved.p")
		fk := tableInfo(t, "c").ForeignKeys[0]
		require.Equal(t, "moved", fk.RefSchema.L)
		require.Equal(t, "p", fk.RefTable.L)
		tk.MustGetErrCode("insert into c values(3,99)", 1452)
		// Reusing the old name must not redirect the cascade.
		tk.MustExec(parent)
		tk.MustExec("insert into p values(1)")
		tk.MustExec("delete from p where id=1")
		tk.MustQuery("select * from c order by id").Check(testkit.Rows("1 1", "2 1"))
		tk.MustExec("delete from moved.p where id=1")
		tk.MustQuery("select * from c").Check(testkit.Rows())
		tk.MustExec("drop table c")
		tk.MustExec("create table c(id int primary key,pid int,foreign key(pid) references c(id))")
		tk.MustExec("insert into c values(1,null),(2,1)")
		tk.MustExec("alter table c rename to moved.c")
		require.Equal(t, "moved", getClonedTableInfoFromDomain(t, "moved", "c", dom).ForeignKeys[0].RefSchema.L)
		tk.MustGetErrCode("delete from moved.c where id=1", 1451)
		tk.MustGetErrCode("insert into moved.c values(3,99)", 1452)
	})
	t.Run("Reorg rename", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(id int primary key,code char(10),unique(code))")
		tk.MustExec("create table c(id int primary key,pcode char(10),foreign key(pcode) references p(code))")
		tk.MustExec("insert into p values(1,'abc')")
		tk.MustExec("insert into c values(10,'abc')")
		tk.MustExec("alter table p change code code_v2 char(20)")
		require.Equal(t, "code_v2", tableInfo(t, "c").ForeignKeys[0].RefCols[0].L)
		tk.MustExec("alter table c change pcode pcode_v2 char(20)")
		fk := tableInfo(t, "c").ForeignKeys[0]
		require.Equal(t, "pcode_v2", fk.Cols[0].L)
		require.Equal(t, "code_v2", fk.RefCols[0].L)
		tk.MustGetErrCode("insert into c values(11,'missing')", 1452)
		tk.MustGetErrCode("delete from p where id=1", 1451)
	})
	t.Run("Supporting primary key and exchange", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int primary key)")
		tk.MustExec("alter table c add foreign key(id) references p(id)")
		require.Empty(t, tableInfo(t, "c").Indices)
		tk.MustExec("create table c2(id int primary key,key dup_idx(id))")
		tk.MustExec("alter table c2 drop index dup_idx, add foreign key(id) references p(id)")
		child := tableInfo(t, "c2")
		require.Empty(t, child.Indices)
		require.Len(t, child.ForeignKeys, 1)
		tk.MustExec("insert into p values(1)")
		tk.MustExec("insert into c values(1)")
		tk.MustExec("create table tmp(id int primary key) partition by range(id) (partition p0 values less than (100))")
		for _, table := range []string{"p", "c"} {
			tk.MustGetDBError("alter table "+table+" partition by hash(id) partitions 2", infoschema.ErrForeignKeyOnPartitioned)
			tk.MustGetDBError("alter table tmp exchange partition p0 with table "+table, dbterror.ErrPartitionExchangeForeignKey)
			tk.MustQuery("select * from " + table).Check(testkit.Rows("1"))
		}
	})
	t.Run("BatchCreateStaleSchemaRetry", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table p(id int)")
		cache := infoschema.NewCache(nil, 1)
		require.True(t, cache.Insert(dom.InfoSchema(), 0))
		db, ok := cache.GetLatest().SchemaByName(ast.NewCIStr("test"))
		require.True(t, ok)
		// Commit a schema diff while keeping the owner's cache at the previous version.
		tk.MustExec("create table c(id int)")
		txn, err := store.Begin()
		require.NoError(t, err)
		defer func() { require.NoError(t, txn.Rollback()) }()
		run := func(name string) (*model.Job, error) {
			job := &model.Job{
				Type: model.ActionCreateTables, Version: model.JobVersion2,
				SchemaID: db.ID, SchemaName: "test", State: model.JobStateRunning,
			}
			job.FillArgs(&model.BatchCreateTableArgs{Tables: []*model.CreateTableArgs{
				{TableInfo: &model.TableInfo{Name: ast.NewCIStr(name)}},
			}})
			return job, ddl.OnCreateTablesForTest(cache, meta.NewMutator(txn), job)
		}
		job, err := run("tmp")
		require.ErrorIs(t, err, kv.ErrTxnRetryable)
		require.ErrorContains(t, err, "owner FK schema is stale")
		require.Equal(t, model.JobStateRunning, job.State)
		require.Zero(t, job.ErrorCount)

		job, err = run("p")
		require.ErrorIs(t, err, infoschema.ErrTableExists)
		require.True(t, job.IsCancelled())
	})
	t.Run("AddForeignKeyParentDiff", func(t *testing.T) {
		tk, other := newSession(t), testkit.NewTestKit(t, store)
		latest := func() *model.SchemaDiff {
			diff, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetSchemaDiff(dom.InfoSchema().SchemaMetaVersion())
			require.NoError(t, err)
			require.NotNil(t, diff)
			return diff
		}
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int primary key,pid int,key(pid))")
		original := tableInfo(t, "p").ID
		const hook = "github.com/pingcap/tidb/pkg/ddl/beforeSubmitAddForeignKey"
		testfailpoint.EnableCall(t, hook, func() { other.MustExec("truncate table test.p") })
		tk.MustExec("alter table c add constraint fk foreign key(pid) references p(id)")
		testfailpoint.Disable(t, hook)
		current := tableInfo(t, "p").ID
		require.NotEqual(t, original, current)
		diff := latest()
		require.Equal(t, model.ActionAddForeignKey, diff.Type)
		require.Len(t, diff.AffectedOpts, 1)
		require.Equal(t, current, diff.AffectedOpts[0].TableID)
		require.Equal(t, diff.SchemaID, diff.AffectedOpts[0].SchemaID)
		tk.MustExec("alter table c add foreign key(pid) references c(id)")
		require.Empty(t, latest().AffectedOpts)
		tk.MustExec("set foreign_key_checks=0")
		tk.MustExec("alter table c add foreign key(pid) references missing(id)")
		require.Empty(t, latest().AffectedOpts)
	})
	t.Run("Partial index rollback", func(t *testing.T) {
		tk, other := newSession(t), testkit.NewTestKit(t, store)
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int primary key,pid int,marker int,key unsafe_idx(pid) where marker is not null)")
		// Reproduce a legacy FK backed only by a partial index (#71405).
		child := tableInfo(t, "c")
		name := ast.NewCIStr
		child.MaxForeignKeyID = 1
		child.ForeignKeys = []*model.FKInfo{{
			ID: 1, Name: name("fk"), State: model.StatePublic, Version: model.FKVersion1,
			RefSchema: name("test"), RefTable: name("p"), RefCols: []ast.CIStr{name("id")}, Cols: []ast.CIStr{name("pid")},
		}}
		db, ok := dom.InfoSchema().SchemaByName(name("test"))
		require.True(t, ok)
		ctx := kv.WithInternalSourceType(t.Context(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			if err := m.UpdateTable(db.ID, child); err != nil {
				return err
			}
			ver, err := m.GenSchemaVersion()
			if err != nil {
				return err
			}
			return m.SetSchemaDiff(&model.SchemaDiff{
				Version: ver, Type: model.ActionAddForeignKey,
				SchemaID: db.ID, TableID: child.ID,
			})
		}))
		require.NoError(t, dom.Reload())
		var cancelled atomic.Bool
		testfailpoint.EnableCall(t, beforeStep, func(job *model.Job) {
			if job.TableName != "c" || job.Type != model.ActionMultiSchemaChange {
				return
			}
			for _, sub := range job.MultiSchemaInfo.SubJobs {
				if sub.Type == model.ActionAddIndex && sub.SchemaState == model.StateDeleteOnly && cancelled.CompareAndSwap(false, true) {
					other.MustExec("admin cancel ddl jobs " + strconv.FormatInt(job.ID, 10))
				}
			}
		})
		tk.MustGetDBError("alter table c add index idx_good(pid), add column extra int", dbterror.ErrCancelledDDLJob)
		require.True(t, cancelled.Load())
		indices := tableInfo(t, "c").Indices
		require.Len(t, indices, 1)
		require.Equal(t, "unsafe_idx", indices[0].Name.L)
	})
	tk := newSession(t)
	t.Run("Column compatibility", func(t *testing.T) {
		tk.MustExec("create table p_sign(a int primary key,s varchar(10) collate utf8mb4_bin,key(s))")
		tk.MustExec("create table c_sign(a int,s varchar(10) collate utf8mb4_bin,foreign key(a) references p_sign(a),foreign key(s) references p_sign(s))")
		for _, table := range []string{"c_sign", "p_sign"} {
			modify := "alter table " + table + " modify column "
			tk.MustGetDBError(modify+"a int unsigned", dbterror.ErrFKIncompatibleColumns)
			tk.MustGetDBError(modify+"s varchar(10) collate utf8mb4_general_ci", dbterror.ErrFKIncompatibleColumns)
		}
		tk.MustExec("create table self_fk(a varchar(10) charset utf8 primary key,b varchar(10) charset utf8,key(b),foreign key(b) references self_fk(a))")
		tk.MustExec("alter table self_fk convert to character set utf8mb4 collate utf8mb4_bin")
		tk.MustGetErrCode("alter table self_fk modify b int", 3780)
	})
	t.Run("Prefix widening", func(t *testing.T) {
		tk.MustExec("create table prefix_p(a tinytext,key(a(255)))")
		tk.MustExec("create table prefix_c(a tinytext,key(a(255)),foreign key(a) references prefix_p(a))")
		for _, table := range []string{"prefix_p", "prefix_c"} {
			tk.MustGetErrCode("alter table "+table+" modify a text", 3780)
			tk.MustExec("insert into " + table + " values('x')")
		}
		tk.MustGetErrCode("insert into prefix_c values('y')", 1452)
	})
	t.Run("Landing", func(t *testing.T) {
		tk.MustExec("set foreign_key_checks=0")
		tk.MustExec("create table landing_child(pid int,foreign key(pid) references landing(id))")
		tk.MustExec("create table dangling(pid int,foreign key(pid) references absent(id))")
		tk.MustExec("set foreign_key_checks=1")
		tk.MustExec("create table part_t(id int primary key) partition by hash(id) partitions 2")
		tk.MustExec("create table ttl_t(id int primary key,d datetime) ttl=d + interval 1 day")
		tk.MustExec("create table bad_t(id bigint primary key)")
		tk.MustExec("create table good_t(id int primary key)")
		require.ErrorIs(t, tk.ExecToErr("rename table part_t to landing"), infoschema.ErrForeignKeyOnPartitioned)
		require.ErrorIs(t, tk.ExecToErr("rename table ttl_t to landing"), dbterror.ErrUnsupportedTTLReferencedByFK)
		tk.MustGetErrCode("rename table bad_t to landing", 3780)
		tk.MustExec("set tidb_mview_enable=on")
		defer tk.MustExec("set tidb_mview_enable=off")
		tk.MustExec("create table mv_base(id int not null)")
		tk.MustExec("create materialized view log on mv_base (id) purge next date_add(now(), interval 1 hour)")
		const mv = " (id,cnt) refresh fast next date_add(now(), interval 1 hour) as select id,count(1) from mv_base group by id"
		for _, sql := range []string{"create view landing as select id from good_t", "create sequence landing", "create materialized view landing" + mv} {
			require.ErrorIs(t, tk.ExecToErr(sql), infoschema.ErrCannotAddForeign)
		}
		tk.MustExec("create materialized view fk_mv" + mv)
		tk.MustExec("alter table fk_mv add index idx(id)")
		require.ErrorIs(t, tk.ExecToErr("create table mv_child(pid int,foreign key(pid) references fk_mv(id))"), infoschema.ErrCannotAddForeign)
		tk.MustExec("rename table good_t to landing")
		tk.MustGetErrCode("insert into landing_child values(1)", 1452)
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")
		require.ErrorIs(t, tk.ExecToErr("rename table landing to tmp, part_t to landing"), infoschema.ErrForeignKeyOnPartitioned)
		require.ErrorIs(t, tk.ExecToErr("create table absent(id int primary key) partition by hash(id) partitions 2"), infoschema.ErrForeignKeyOnPartitioned)
		require.ErrorIs(t, tk.ExecToErr("create table absent(id int primary key, d datetime) ttl=d + interval 1 day"), dbterror.ErrUnsupportedTTLReferencedByFK)
	})
	t.Run("Swap", func(t *testing.T) {
		tk.MustExec("create table swap_p(a int unique,b int unique)")
		tk.MustExec("create table swap_c(x int,y int, foreign key(x) references swap_p(a),foreign key(y) references swap_p(b))")
		tk.MustExec("rename table swap_p to tmp, swap_c to swap_p, tmp to swap_c")
		tk.MustExec("alter table swap_c change a aa int, change b bb int")
		tk.MustQuery("select column_name,referenced_table_name,referenced_column_name from information_schema.key_column_usage where table_schema='test' and table_name='swap_p' and referenced_table_name is not null order by column_name").Check(testkit.Rows("x swap_c aa", "y swap_c bb"))
		tk.MustExec("insert into swap_c values(1,2)")
		tk.MustExec("insert into swap_p values(1,2)")
		tk.MustGetErrCode("insert into swap_p values(1,3)", 1452)
	})
	t.Run("SetNull", func(t *testing.T) {
		tk.MustExec("create table nullable(id int primary key,pid int,foreign key(pid) references nullable(id) on delete set null)")
		var steps atomic.Int32
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type == model.ActionModifyColumn {
				steps.Add(1)
			}
		})
		require.ErrorIs(t, tk.ExecToErr("alter table nullable modify pid int not null"), infoschema.ErrForeignKeyColumnNotNull)
		require.Zero(t, steps.Load())
		tk.MustExec("alter table nullable modify pid int default 1")
		require.Positive(t, steps.Load())
	})
	t.Run("Recovery", func(t *testing.T) {
		if ddlutil.IsEmulatorGCEnable() {
			ddlutil.EmulatorGCDisable()
			defer ddlutil.EmulatorGCEnable()
		}
		tk.MustExec("replace into mysql.tidb values ('tikv_gc_safe_point','20200101-00:00:00 +0000 UTC','')")
		tk.MustExec("create database orig")
		tk.MustExec("create table orig.p(id int primary key)")
		tk.MustExec("create table orig.c(pid int,foreign key(pid) references orig.p(id))")
		tk.MustExec("insert into orig.p values(1)")
		tk.MustExec("insert into orig.c values(1)")
		tk.MustExec("set global tidb_enable_foreign_key=0")
		defer tk.MustExec("set global tidb_enable_foreign_key=1")
		tk.MustExec("create table orig.legacy(pid int,foreign key(pid) references orig.p(id))")
		tk.MustExec("set global tidb_enable_foreign_key=1")
		tk.MustExec("drop database orig")
		tk.MustExec("flashback database orig to restored")
		legacy, err := dom.InfoSchema().TableInfoByName(ast.NewCIStr("restored"), ast.NewCIStr("legacy"))
		require.NoError(t, err)
		require.EqualValues(t, model.FKVersion0, legacy.ForeignKeys[0].Version)
		require.Equal(t, "restored", legacy.ForeignKeys[0].RefSchema.L)
		show := tk.MustQuery("show create table restored.legacy").Rows()[0][1].(string)
		require.Contains(t, show, "REFERENCES")
		require.NotContains(t, show, "`orig`")
		restored, err := dom.InfoSchema().TableInfoByName(ast.NewCIStr("restored"), ast.NewCIStr("c"))
		require.NoError(t, err)
		require.Equal(t, "restored", restored.ForeignKeys[0].RefSchema.L)
		tk.MustGetErrCode("insert into restored.c values(2)", 1452)
		tk.MustGetErrCode("delete from restored.p", 1451)
		tk.MustExec("create database outgoing")
		tk.MustExec("create table outgoing.c(pid int,foreign key(pid) references restored.p(id))")
		tk.MustExec("drop database outgoing")
		require.ErrorIs(t, tk.ExecToErr("flashback database outgoing"), dbterror.ErrGeneralUnsupportedDDL)
		tk.MustExec("drop database restored")
		tk.MustExec("set foreign_key_checks=0")
		tk.MustExec("create table external_fk(pid int,foreign key(pid) references target.p(id))")
		tk.MustExec("set foreign_key_checks=1")
		require.ErrorIs(t, tk.ExecToErr("flashback database restored to target"), dbterror.ErrGeneralUnsupportedDDL)
	})
	tk.MustExec("create table retry_fk(id int, key(id), a int, key i(a))")
	tk.MustExec("create table retry_child(pid int,foreign key(pid) references retry_fk(id))")
	t.Run("Batch", func(t *testing.T) {
		batch := tableInfo(t, "retry_child")
		batch.Name = ast.NewCIStr("batch_fk")
		tk.Session().SetValue(sessionctx.QueryString, "skip")
		checkRetry(t, "retry_fk", "retry_fk", func() {
			require.NoError(t, dom.DDLExecutor().BatchCreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), []*model.TableInfo{batch}, ddl.WithOnExist(ddl.OnExistError)))
		})
	})
	for _, sql := range []string{"rename index i to j", "alter index j invisible", "alter column a set default 2", "shard_row_id_bits=2", "modify a int default 3"} {
		t.Run(sql, func(t *testing.T) {
			checkRetry(t, "retry_fk", "retry_child", func() { tk.MustExec("alter table retry_fk " + sql) })
		})
	}
}

// Without MDL the transaction must remain open until the schema change finishes.
func waitForFKSchemaSync(t *testing.T, observer *testkit.TestKit, table string, mdl bool, done <-chan error) bool {
	t.Helper()
	var rows [][]any
	require.Eventually(t, func() bool {
		if len(done) > 0 {
			return true
		}
		if !mdl {
			return false
		}
		// MustQuery compares two information_schema reads, but registration can occur between them.
		rows = observer.MustQueryWithContext(context.Background(), `
     select m.table_ids from mysql.tidb_mdl_info m join information_schema.tables t
     on find_in_set(t.tidb_table_id,m.table_ids)
     where t.table_schema='test' and t.table_name=?`, table).Rows()
		return len(rows) > 0
	}, 20*time.Second, 20*time.Millisecond)
	for _, row := range rows {
		ids := strings.Split(row[0].(string), ",")
		seen := make(map[string]bool, len(ids))
		for _, id := range ids {
			require.False(t, seen[id], "duplicate MDL table ID %s in %v", id, ids)
			seen[id] = true
		}
	}
	return len(rows) > 0
}

func TestForeignKeyRelatedMDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	modes := []bool{true}
	if kerneltype.IsClassic() {
		modes = append(modes, false)
	}
	const create = "create table c(pid int,constraint fk foreign key(pid) references p(id) on delete cascade)"
	const addFK = "alter table c add constraint fk foreign key(pid) references p(id)"
	for _, mdl := range modes {
		for _, tc := range []struct {
			op, locked, childDDL, sql string
		}{
			{"create", "p", "", create},
			{"add", "p", "create table c(pid int,key(pid))", addFK},
			{"msc add", "p", "create table c(pid int)", addFK},
			{"drop", "p", create, "alter table c drop foreign key fk"},
			{"rename", "c", create, "rename table p to p2"},
			{"change", "c", create, "alter table p change id id2 int"},
			{"msc drop", "p", create, "alter table c add column extra int, drop foreign key fk"},
			{"msc change", "c", create, "alter table p add column extra int, change id id2 int"},
		} {
			op, locked := tc.op, tc.locked
			if !mdl && tc.childDDL == create {
				continue
			}
			t.Run(op+"/mdl="+strconv.FormatBool(mdl), func(t *testing.T) {
				a, b, observer := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
				a.MustExec("use test")
				b.MustExec("use test")
				if !mdl {
					a.MustExec("set global tidb_enable_metadata_lock=0")
					defer a.MustExec("set global tidb_enable_metadata_lock=1")
				}
				defer a.MustExec("drop table if exists c,p,p2")
				a.MustExec("create table p(id int primary key)")
				a.MustExec("insert into p values(1)")
				if tc.childDDL != "" {
					a.MustExec(tc.childDDL)
					a.MustExec("insert into c values(1)")
				}
				checkSkipVersion := op == "msc drop" || op == "msc change"
				var skippedJobID atomic.Int64
				if checkSkipVersion {
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeValidateTableFKTransition", func(job *model.Job, _ *model.TableInfo) {
						if (job.Type == model.ActionDropForeignKey || job.Type == model.ActionModifyColumn) && job.MultiSchemaInfo != nil && job.MultiSchemaInfo.SkipVersion {
							skippedJobID.Store(job.ID)
						}
					})
				}
				a.MustExec("begin pessimistic")
				defer a.MustExec("rollback")
				a.MustQuery("select * from " + locked).Check(testkit.Rows("1"))
				if locked == "p" && op != "msc drop" {
					a.MustExec("delete from p where id=1")
				}
				done := make(chan error, 1)
				go func() {
					_, err := b.Exec(tc.sql)
					done <- err
				}()
				registered := waitForFKSchemaSync(t, observer, locked, mdl, done)
				_, commitErr := a.Exec("commit")
				ddlErr := <-done
				if tc.sql == addFK {
					if commitErr == nil {
						require.ErrorContains(t, ddlErr, "1452")
					} else {
						require.NoError(t, ddlErr)
						require.ErrorContains(t, commitErr, "8028")
						a.MustQuery("select count(*) from c join p on pid=id").Check(testkit.Rows("1"))
					}
					return
				}
				require.NoError(t, ddlErr)
				if mdl {
					require.True(t, registered)
					require.NoError(t, commitErr)
				} else {
					require.ErrorContains(t, commitErr, "8028")
				}
				if checkSkipVersion {
					require.Positive(t, skippedJobID.Load())
					history, err := ddl.GetHistoryJobByID(a.Session(), skippedJobID.Load())
					require.NoError(t, err)
					diff, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetSchemaDiff(history.BinlogInfo.SchemaVersion)
					require.NoError(t, err)
					require.NotNil(t, diff)
					require.Equal(t, model.ActionMultiSchemaChange, diff.Type)
					related := getClonedTableInfoFromDomain(t, "test", locked, dom)
					seen := map[int64]bool{diff.TableID: true}
					for _, opt := range diff.AffectedOpts {
						require.False(t, seen[opt.TableID], "duplicate table ID %d", opt.TableID)
						seen[opt.TableID] = true
					}
					require.True(t, seen[related.ID], "missing %s in schema diff", locked)
				}
				switch op {
				case "create":
					if mdl {
						a.MustGetErrCode("insert into c values(1)", 1452)
					} else {
						a.MustExec("insert into c values(1)")
					}
					a.MustQuery("select count(*) from c left join p on pid=id where id is null").Check(testkit.Rows("0"))
				case "msc change":
					a.MustQuery("select referenced_column_name from information_schema.key_column_usage where table_schema='test' and table_name='c' and constraint_name='fk'").Check(testkit.Rows("id2"))
					a.MustExec("delete from p where id2=1")
					a.MustQuery("select * from c").Check(testkit.Rows())
				case "msc drop":
					a.MustExec("delete from p where id=1")
					a.MustQuery("select pid from c").Check(testkit.Rows("1"))
				case "drop":
					a.MustQuery("select * from c").Check(testkit.Rows())
				}
			})
		}
	}
	testkit.NewTestKit(t, store).MustQuery("select @@global.tidb_enable_metadata_lock").Check(testkit.Rows("1"))
}
