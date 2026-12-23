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
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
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
	t.Run("AddPrimaryKeyWithSetNullForeignKey", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int, pid int, key(pid), " +
			"constraint fk foreign key (pid) references p(id) on delete set null)")
		tk.MustGetErrCode("alter table c add primary key (pid)", 1830)
		tbl, err := dom.InfoSchema().TableByName(
			context.Background(), ast.NewCIStr("test"), ast.NewCIStr("c"))
		require.NoError(t, err)
		require.Len(t, tbl.Meta().Indices, 1)
		require.Equal(t, "pid", tbl.Meta().Indices[0].Name.L)
		tk.MustExec("insert into c values (1, null)")
	})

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

func TestDropForeignKeyDuplicateObjects(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p(id int primary key)")
	tk.MustGetErrMsg("drop table p, p", "[schema:1051]Unknown table 'test.p'")
	for _, objects := range []string{"p, p, c", "p, c, c", "p, c, p, c", "P, p, C", "p, missing, p, c"} {
		tk.MustExec("create table p(id int primary key)")
		tk.MustExec("create table c(id int primary key, pid int, foreign key(pid) references p(id))")
		tk.MustExec("insert into p values (1)")
		tk.MustExec("insert into c values (1,1)")
		tk.MustExec("drop table if exists " + objects)
		tk.MustQuery("show tables like 'p'").Check(testkit.Rows())
		tk.MustQuery("show tables like 'c'").Check(testkit.Rows())
	}
}

func TestForeignKeyRenameCase(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p(id int primary key)")
	tk.MustExec("create table c(pid int, foreign key(pid) references p(id))")
	tk.MustGetErrCode("rename table p to P", 1050)
	tk.MustExec("rename table p to tmp, tmp to P")
	tk.MustQuery("select referenced_table_name from information_schema.key_column_usage where table_schema='test' and table_name='c' and referenced_table_name is not null").Check(testkit.Rows("P"))
}

func TestForeignKeyDropOrderBoundaries(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database fk_other")
	tk.MustExec("use test")
	tk.MustExec("create table p(id int primary key)")
	tk.MustExec("create table fk_other.p(id int primary key, pid int, foreign key(pid) references test.p(id))")
	tk.MustExec("drop table test.p, fk_other.p")
	tk.MustExec("create table self_ref(id int primary key, pid int, foreign key(pid) references self_ref(id))")
	tk.MustExec("drop table if exists self_ref,self_ref")
	tk.MustExec("create table a(id int primary key, pid int)")
	tk.MustExec("create table b(id int primary key, pid int, foreign key(pid) references a(id))")
	tk.MustExec("alter table a add foreign key(pid) references b(id)")
	tk.MustExec("create table unrelated(id int primary key)")
	err := tk.ExecToErr("drop table if exists unrelated,a,a,b")
	require.Error(t, err)
	require.Contains(t, err.Error(), "[ddl:3730]")
	tk.MustQuery("show tables like 'unrelated'").Check(testkit.Rows("unrelated"))
	tk.MustQuery("show tables like 'a'").Check(testkit.Rows("a"))
	tk.MustQuery("show tables like 'b'").Check(testkit.Rows("b"))
	tk.MustExec("set foreign_key_checks=0")
	tk.MustExec("drop table if exists unrelated,a,a,b")
	tk.MustQuery("show tables like 'unrelated'").Check(testkit.Rows())
	tk.MustQuery("show tables like 'a'").Check(testkit.Rows())
	tk.MustQuery("show tables like 'b'").Check(testkit.Rows())
}

func TestCancelCreateTableWithForeignKeysInDeleteOnly(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tkCancel := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tkCancel.MustExec("use test")
	tk.MustExec("create table parent (a int primary key)")

	var cancelRows [][]any
	var cancelRunErr error
	intercepted := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionCreateTable && job.TableName == "child" && job.SchemaState == model.StateDeleteOnly && !intercepted {
			intercepted = true
			rs, err := tkCancel.Exec("admin cancel ddl jobs " + strconv.FormatInt(job.ID, 10))
			cancelRunErr = err
			if err == nil {
				cancelRows = tkCancel.ResultSetToResult(rs, "").Rows()
			}
		}
	})
	tk.MustExec("create table child (a int, foreign key (a) references parent(a))")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

	require.True(t, intercepted)
	require.NoError(t, cancelRunErr)
	require.Len(t, cancelRows, 1)
	require.Contains(t, cancelRows[0][1].(string), "[ddl:8226]")
	require.Contains(t, cancelRows[0][1].(string), "can't be cancelled now")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("insert into child values (1)")
	tk.MustExec("alter table child add column b int")
}

func TestForeignKeyDropConcurrentRename(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	other := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	other.MustExec("use test")
	for _, ifExists := range []bool{false, true} {
		for _, recreate := range []bool{false, true} {
			tk.MustExec("create table p(id int primary key)")
			tk.MustExec("create table c(id int primary key, pid int, foreign key(pid) references p(id))")
			tk.MustExec("insert into p values (1)")
			tk.MustExec("insert into c values (1,1)")
			called := false
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterPlanForeignKeyDrop", func() {
				called = true
				other.MustExec("rename table c to c2")
				if recreate {
					other.MustExec("create table c(id int primary key)")
				}
			})
			sql := "drop table p,c"
			if ifExists {
				sql = "drop table if exists p,c"
			}
			err := tk.ExecToErr(sql)
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterPlanForeignKeyDrop")
			require.True(t, called)
			require.Error(t, err, "ifExists=%v recreate=%v", ifExists, recreate)
			t.Logf("ifExists=%v recreate=%v error=%v", ifExists, recreate, err)
			tk.MustQuery("select * from p").Check(testkit.Rows("1"))
			tk.MustQuery("select * from c2").Check(testkit.Rows("1 1"))
			require.Error(t, tk.ExecToErr("insert into c2 values (2,999)"))
			tk.MustExec("drop table if exists c2,c,p")
		}
	}
}

func TestAddForeignKeyParentDML(t *testing.T) {
	for _, mdl := range []bool{true, false} {
		for _, msc := range []bool{false, true} {
			t.Run("mdl="+strconv.FormatBool(mdl)+"/msc="+strconv.FormatBool(msc), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				a, b, observer := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
				a.MustExec("set global tidb_enable_metadata_lock=" + strconv.FormatBool(mdl))
				defer a.MustExec("set global tidb_enable_metadata_lock=1")
				a.MustExec("use test")
				b.MustExec("use test")
				a.MustExec("create table p(id int primary key)")
				if msc {
					a.MustExec("create table c(pid int)")
				} else {
					a.MustExec("create table c(pid int, key(pid))")
				}
				a.MustExec("insert into p values(1)")
				a.MustExec("insert into c values(1)")
				a.MustExec("begin pessimistic")
				a.MustQuery("select * from p").Check(testkit.Rows("1"))
				a.MustExec("delete from p where id=1")
				done := make(chan error, 1)
				go func() {
					_, err := b.Exec("alter table c add constraint fk foreign key(pid) references p(id)")
					done <- err
				}()
				// With MDL, observe registration before releasing the parent lock. Without MDL, let the DDL finish first.
				if mdl {
					require.Eventually(t, func() bool {
						return len(done) > 0 || len(observer.MustQuery("select 1 from mysql.tidb_mdl_info m join information_schema.tables t on find_in_set(t.tidb_table_id,m.table_ids) where t.table_schema='test' and t.table_name='p'").Rows()) > 0
					}, 20*time.Second, 20*time.Millisecond)
				} else {
					require.Eventually(t, func() bool { return len(done) > 0 }, 20*time.Second, 20*time.Millisecond)
				}
				_, commitErr := a.Exec("commit")
				ddlErr := <-done
				if commitErr == nil {
					require.ErrorContains(t, ddlErr, "1452")
				} else {
					require.NoError(t, ddlErr)
					require.Contains(t, commitErr.Error(), "8028")
				}
				if ddlErr == nil {
					a.MustQuery("select count(*) from c join p on pid=id").Check(testkit.Rows("1"))
				}
			})
		}
	}
}
