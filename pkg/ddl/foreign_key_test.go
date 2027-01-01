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
	"strings"
	"sync"
	"sync/atomic"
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
	require.Equal(t, "[ddl:1701]Cannot truncate a table referenced in a foreign key constraint (`test`.`t2` CONSTRAINT `fk`)", dropErr.Error())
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

func TestForeignKeyCheckIgnoreNonPublicDroppingIndex(t *testing.T) {
	t.Run("child drop index restrict", func(t *testing.T) {
		store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("set @@foreign_key_checks=1")
		tk2.MustExec("use test")

		tk.MustExec("create table p (id int primary key)")
		tk.MustExec("create table c (id int primary key, pid int, ts int, key fk_old(pid), key pid_ts(pid, ts), constraint fk foreign key (pid) references p(id))")
		tk.MustExec("insert into p values (1), (2), (3), (4), (5)")
		tk.MustExec("insert into c values (20, 2, 0), (30, 3, 0)")

		var (
			sawDeleteOnly  atomic.Bool
			sawDeleteReorg atomic.Bool
			insertErrs     []error
			explainPlan    string
			deleteNewErr   error
			updateNewErr   error
			deleteOldErr   error
			deleteReorgErr error
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionDropIndex || job.TableName != "c" {
				return
			}
			switch job.SchemaState {
			case model.StateDeleteOnly:
				sawDeleteOnly.Store(true)
				if _, err := tk2.Exec("insert into c values (10, 1, 0)"); err != nil {
					insertErrs = append(insertErrs, err)
				}
				if _, err := tk2.Exec("insert into c values (40, 4, 0)"); err != nil {
					insertErrs = append(insertErrs, err)
				}
				if rs, err := tk2.Exec("explain delete from p where id = 1"); err == nil {
					rows := tk2.ResultSetToResult(rs, "explain delete").Rows()
					var b strings.Builder
					for _, row := range rows {
						for _, col := range row {
							b.WriteString(col.(string))
							b.WriteByte(' ')
						}
					}
					explainPlan = b.String()
				}
				deleteNewErr = tk2.ExecToErr("delete from p where id = 1")
				updateNewErr = tk2.ExecToErr("update p set id = 44 where id = 4")
				deleteOldErr = tk2.ExecToErr("delete from p where id = 2")
			case model.StateDeleteReorganization:
				sawDeleteReorg.Store(true)
				if _, err := tk2.Exec("insert into c values (50, 5, 0)"); err != nil {
					insertErrs = append(insertErrs, err)
				}
				deleteReorgErr = tk2.ExecToErr("delete from p where id = 5")
			}
		})

		tk.MustExec("alter table c drop index fk_old")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

		require.True(t, sawDeleteOnly.Load())
		require.True(t, sawDeleteReorg.Load())
		require.Empty(t, insertErrs)
		require.Contains(t, explainPlan, "pid_ts")
		require.NotContains(t, explainPlan, "fk_old")
		require.ErrorContains(t, deleteNewErr, "1451")
		require.ErrorContains(t, updateNewErr, "1451")
		require.ErrorContains(t, deleteOldErr, "1451")
		require.ErrorContains(t, deleteReorgErr, "1451")
		tk.MustQuery("select c.* from c left join p on p.id = c.pid where p.id is null order by c.id").Check(testkit.Rows())
		tk.MustExec("admin check table c")
		tk.MustExec("admin check table p")
	})

	t.Run("child drop index cascade and set null", func(t *testing.T) {
		store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("set @@foreign_key_checks=1")
		tk2.MustExec("use test")

		tk.MustExec("create table p_cas (id int primary key)")
		tk.MustExec("create table c_cas (id int primary key, pid int, ts int, key fk_old(pid), key pid_ts(pid, ts), constraint fk_cas foreign key (pid) references p_cas(id) on delete cascade on update set null)")
		tk.MustExec("insert into p_cas values (1), (2)")

		var (
			sawDeleteOnly atomic.Bool
			opErrs        []error
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionDropIndex || job.TableName != "c_cas" || job.SchemaState != model.StateDeleteOnly {
				return
			}
			sawDeleteOnly.Store(true)
			for _, sql := range []string{
				"insert into c_cas values (10, 1, 0)",
				"insert into c_cas values (20, 2, 0)",
				"delete from p_cas where id = 1",
				"update p_cas set id = 22 where id = 2",
			} {
				if _, err := tk2.Exec(sql); err != nil {
					opErrs = append(opErrs, err)
				}
			}
		})

		tk.MustExec("alter table c_cas drop index fk_old")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

		require.True(t, sawDeleteOnly.Load())
		require.Empty(t, opErrs)
		tk.MustQuery("select id, pid from c_cas order by id").Check(testkit.Rows("20 <nil>"))
		tk.MustExec("admin check table c_cas")
	})

	t.Run("parent drop index", func(t *testing.T) {
		store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("set @@foreign_key_checks=1")
		tk2.MustExec("use test")

		tk.MustExec("create table p_idx (id int primary key, a int, b int, key idx_old(a), key idx_new(a, b))")
		tk.MustExec("create table c_idx (id int primary key, pa int, key idx_pa(pa), constraint fk_p foreign key (pa) references p_idx(a))")

		var (
			sawDeleteOnly atomic.Bool
			insertParent  error
			insertValid   error
			insertInvalid error
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.Type != model.ActionDropIndex || job.TableName != "p_idx" || job.SchemaState != model.StateDeleteOnly {
				return
			}
			sawDeleteOnly.Store(true)
			insertParent = tk2.ExecToErr("insert into p_idx values (1, 100, 0)")
			insertValid = tk2.ExecToErr("insert into c_idx values (10, 100)")
			insertInvalid = tk2.ExecToErr("insert into c_idx values (20, 999)")
		})

		tk.MustExec("alter table p_idx drop index idx_old")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

		require.True(t, sawDeleteOnly.Load())
		require.NoError(t, insertParent)
		require.NoError(t, insertValid)
		require.ErrorContains(t, insertInvalid, "1452")
		tk.MustQuery("select id, pa from c_idx order by id").Check(testkit.Rows("10 100"))
		tk.MustExec("admin check table p_idx")
		tk.MustExec("admin check table c_idx")
	})

	t.Run("add foreign key auto index write only and write reorg fallback", func(t *testing.T) {
		store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("set @@foreign_key_checks=1")
		tk2.MustExec("use test")

		tk.MustExec("create table p_add (id int primary key)")
		tk.MustExec("create table c_add (id int primary key, pid int)")
		tk.MustExec("insert into p_add values (1), (2), (3)")
		tk.MustExec("insert into c_add values (10, 1)")

		var (
			sawWriteOnly      atomic.Bool
			sawWriteReorg     atomic.Bool
			deleteRefWOErr    error
			deleteFreeWOErr   error
			deleteRefReorgErr error
			deleteFreeReorg   error
		)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
			if job.TableName != "c_add" {
				return
			}
			var fkState model.SchemaState
			switch {
			case job.Type == model.ActionAddForeignKey:
				fkState = job.SchemaState
			case job.Type == model.ActionMultiSchemaChange && job.MultiSchemaInfo != nil:
				for _, sub := range job.MultiSchemaInfo.SubJobs {
					if sub.Type == model.ActionAddForeignKey {
						fkState = sub.SchemaState
						break
					}
				}
			default:
				return
			}
			switch fkState {
			case model.StateWriteOnly:
				if sawWriteOnly.CompareAndSwap(false, true) {
					deleteRefWOErr = tk2.ExecToErr("delete from p_add where id = 1")
					deleteFreeWOErr = tk2.ExecToErr("delete from p_add where id = 2")
				}
			case model.StateWriteReorganization:
				if sawWriteReorg.CompareAndSwap(false, true) {
					deleteRefReorgErr = tk2.ExecToErr("delete from p_add where id = 1")
					deleteFreeReorg = tk2.ExecToErr("delete from p_add where id = 3")
				}
			}
		})

		tk.MustExec("alter table c_add add constraint fk_add foreign key (pid) references p_add(id)")
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

		require.True(t, sawWriteOnly.Load())
		require.True(t, sawWriteReorg.Load())
		require.ErrorContains(t, deleteRefWOErr, "1451")
		require.NoError(t, deleteFreeWOErr)
		require.ErrorContains(t, deleteRefReorgErr, "1451")
		require.NoError(t, deleteFreeReorg)
	})

	t.Run("ddl validation ignores non-public dropping indexes", func(t *testing.T) {
		store := testkit.CreateMockStoreWithSchemaLease(t, testLease)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("set @@foreign_key_checks=1")
		tk2.MustExec("use test")
		tk3 := testkit.NewTestKit(t, store)
		tk3.MustExec("set @@foreign_key_checks=1")
		tk3.MustExec("use test")

		tk.MustExec("create table p (id int primary key)")
		tk.MustExec("create table c_ddl (id int primary key, pid int, key idx1(pid), key idx2(pid), constraint fk_ddl foreign key (pid) references p(id))")
		tk.MustExec("create table p_ddl (id int primary key, a int, key idx_a(a))")
		tk.MustExec("create table c_existing (id int primary key, pa int, key idx_pa(pa))")
		tk.MustExec("create table c_auto (id int primary key, pid int, key idx_old(pid))")

		runAsync := func(kit *testkit.TestKit, sql string, errCh chan<- error) {
			go func() {
				errCh <- kit.ExecToErr(sql)
			}()
		}

		// Case 1: c_ddl drop index idx2 must be rejected before submission while idx1 is StateWriteOnly.
		{
			var (
				outerOnce         sync.Once
				submittedDropIdx2 atomic.Bool
				dropIdx2TimedOut  atomic.Bool
				sawCDDLWriteOnly  atomic.Bool
			)
			outerSubmitted := make(chan struct{})
			dropIdx2Submitted := make(chan struct{}, 1)
			dropIdx2ErrCh := make(chan error, 1)

			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
				isOuter := false
				outerOnce.Do(func() {
					isOuter = true
					close(outerSubmitted)
				})
				if isOuter {
					return
				}
				submittedDropIdx2.Store(true)
				select {
				case dropIdx2Submitted <- struct{}{}:
				default:
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionDropIndex && job.TableName == "c_ddl" && job.SchemaState == model.StateWriteOnly {
					if sawCDDLWriteOnly.CompareAndSwap(false, true) {
						select {
						case <-outerSubmitted:
						case <-time.After(10 * time.Second):
							dropIdx2TimedOut.Store(true)
							return
						}
						runAsync(tk2, "alter table c_ddl drop index idx2", dropIdx2ErrCh)
						select {
						case <-dropIdx2Submitted:
						case err := <-dropIdx2ErrCh:
							dropIdx2ErrCh <- err
						case <-time.After(10 * time.Second):
							dropIdx2TimedOut.Store(true)
						}
					}
				}
			})

			tk.MustExec("alter table c_ddl drop index idx1")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

			require.True(t, sawCDDLWriteOnly.Load())
			require.False(t, dropIdx2TimedOut.Load())
			require.False(t, submittedDropIdx2.Load())
			require.ErrorContains(t, <-dropIdx2ErrCh, "[ddl:1553]")
		}

		// Case 2: CREATE TABLE and ALTER TABLE ADD FOREIGN KEY referencing p_ddl(a) must fail while idx_a is StateDeleteOnly.
		{
			var (
				outerOnce         sync.Once
				submittedPDDL     atomic.Bool
				pDDLTimedOut      atomic.Bool
				sawPDDLDeleteOnly atomic.Bool
			)
			outerSubmitted := make(chan struct{})
			pDDLSubmitted := make(chan struct{}, 2)
			createBadErrCh := make(chan error, 1)
			alterExistingErrCh := make(chan error, 1)

			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
				isOuter := false
				outerOnce.Do(func() {
					isOuter = true
					close(outerSubmitted)
				})
				if isOuter {
					return
				}
				submittedPDDL.Store(true)
				select {
				case pDDLSubmitted <- struct{}{}:
				default:
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionDropIndex && job.TableName == "p_ddl" && job.SchemaState == model.StateDeleteOnly {
					if sawPDDLDeleteOnly.CompareAndSwap(false, true) {
						select {
						case <-outerSubmitted:
						case <-time.After(10 * time.Second):
							pDDLTimedOut.Store(true)
							return
						}
						runAsync(tk2, "create table c_bad (id int primary key, pa int, foreign key (pa) references p_ddl(a))", createBadErrCh)
						select {
						case <-pDDLSubmitted:
						case err := <-createBadErrCh:
							createBadErrCh <- err
						case <-time.After(10 * time.Second):
							pDDLTimedOut.Store(true)
							return
						}
						runAsync(tk3, "alter table c_existing add foreign key (pa) references p_ddl(a)", alterExistingErrCh)
						select {
						case <-pDDLSubmitted:
						case err := <-alterExistingErrCh:
							alterExistingErrCh <- err
						case <-time.After(10 * time.Second):
							pDDLTimedOut.Store(true)
						}
					}
				}
			})

			tk.MustExec("alter table p_ddl drop index idx_a")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

			require.True(t, sawPDDLDeleteOnly.Load())
			require.False(t, pDDLTimedOut.Load())
			require.False(t, submittedPDDL.Load())
			require.ErrorContains(t, <-createBadErrCh, "[schema:1822]")
			require.ErrorContains(t, <-alterExistingErrCh, "[schema:1822]")
		}

		// Case 3: ADD FOREIGN KEY on c_auto while idx_old is StateDeleteOnly must auto-create fk_auto and succeed.
		{
			var (
				outerOnce       sync.Once
				autoSubmitted   atomic.Bool
				autoTimedOut    atomic.Bool
				sawCAutoDelOnly atomic.Bool
			)
			outerSubmitted := make(chan struct{})
			submittedAuto := make(chan struct{}, 1)
			addFKErrCh := make(chan error, 1)

			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted", func() {
				isOuter := false
				outerOnce.Do(func() {
					isOuter = true
					close(outerSubmitted)
				})
				if isOuter {
					return
				}
				autoSubmitted.Store(true)
				select {
				case submittedAuto <- struct{}{}:
				default:
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionDropIndex && job.TableName == "c_auto" && job.SchemaState == model.StateDeleteOnly {
					if sawCAutoDelOnly.CompareAndSwap(false, true) {
						select {
						case <-outerSubmitted:
						case <-time.After(10 * time.Second):
							autoTimedOut.Store(true)
							return
						}
						runAsync(tk2, "alter table c_auto add constraint fk_auto foreign key (pid) references p(id)", addFKErrCh)
						select {
						case <-submittedAuto:
						case err := <-addFKErrCh:
							addFKErrCh <- err
						case <-time.After(10 * time.Second):
							autoTimedOut.Store(true)
						}
					}
				}
			})

			tk.MustExec("alter table c_auto drop index idx_old")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/waitJobSubmitted")
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")

			require.True(t, sawCAutoDelOnly.Load())
			require.False(t, autoTimedOut.Load())
			require.True(t, autoSubmitted.Load())
			require.NoError(t, <-addFKErrCh)
			tk.MustQuery("show index from c_auto").CheckAt([]int{2}, testkit.Rows("PRIMARY", "fk_auto"))
			tk.MustQuery("select constraint_name from information_schema.referential_constraints where constraint_schema='test' and table_name='c_auto'").Check(testkit.Rows("fk_auto"))
		}
	})
}
