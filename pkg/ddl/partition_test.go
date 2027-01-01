// Copyright 2020 PingCAP, Inc.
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
	"errors"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDropAndTruncatePartition(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomainWithSchemaLease(t, testLease)

	dbInfo, err := testSchemaInfo(store, "test_partition")
	require.NoError(t, err)
	de := domain.DDLExecutor().(ddl.ExecutorForTest)
	testCreateSchema(t, testkit.NewTestKit(t, store).Session(), de, dbInfo)
	// generate 5 partition in tableInfo.
	tblInfo, partIDs := buildTableInfoWithPartition(t, store)
	ctx := testkit.NewTestKit(t, store).Session()
	testCreateTable(t, ctx, de, dbInfo, tblInfo)
	testDropPartition(t, ctx, de, dbInfo, tblInfo, []string{"p0", "p1"})

	newIDs, err := genGlobalIDs(store, 2)
	require.NoError(t, err)
	testTruncatePartition(t, ctx, de, dbInfo, tblInfo, []int64{partIDs[3], partIDs[4]}, newIDs)
}

func buildTableInfoWithPartition(t *testing.T, store kv.Storage) (*model.TableInfo, []int64) {
	tbl := &model.TableInfo{
		Name: ast.NewCIStr("t"),
	}
	tbl.MaxColumnID++
	col := &model.ColumnInfo{
		Name:      ast.NewCIStr("c"),
		Offset:    0,
		State:     model.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeLong),
		ID:        tbl.MaxColumnID,
	}
	genIDs, err := genGlobalIDs(store, 1)
	require.NoError(t, err)
	tbl.ID = genIDs[0]
	tbl.Columns = []*model.ColumnInfo{col}
	tbl.Charset = "utf8"
	tbl.Collate = "utf8_bin"

	partIDs, err := genGlobalIDs(store, 5)
	require.NoError(t, err)
	partInfo := &model.PartitionInfo{
		Type:   ast.PartitionTypeRange,
		Expr:   tbl.Columns[0].Name.L,
		Enable: true,
		Definitions: []model.PartitionDefinition{
			{
				ID:       partIDs[0],
				Name:     ast.NewCIStr("p0"),
				LessThan: []string{"100"},
			},
			{
				ID:       partIDs[1],
				Name:     ast.NewCIStr("p1"),
				LessThan: []string{"200"},
			},
			{
				ID:       partIDs[2],
				Name:     ast.NewCIStr("p2"),
				LessThan: []string{"300"},
			},
			{
				ID:       partIDs[3],
				Name:     ast.NewCIStr("p3"),
				LessThan: []string{"400"},
			},
			{
				ID:       partIDs[4],
				Name:     ast.NewCIStr("p4"),
				LessThan: []string{"500"},
			},
		},
	}
	tbl.Partition = partInfo
	return tbl, partIDs
}

func buildDropPartitionJob(dbInfo *model.DBInfo, tblInfo *model.TableInfo, partNames []string) (*model.Job, *model.TablePartitionArgs) {
	return &model.Job{
		Version:     model.GetJobVerInUse(),
		SchemaID:    dbInfo.ID,
		SchemaName:  dbInfo.Name.L,
		TableID:     tblInfo.ID,
		TableName:   tblInfo.Name.L,
		SchemaState: model.StatePublic,
		Type:        model.ActionDropTablePartition,
		BinlogInfo:  &model.HistoryInfo{},
	}, &model.TablePartitionArgs{PartNames: partNames}
}

func testDropPartition(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo, tblInfo *model.TableInfo, partNames []string) *model.Job {
	job, args := buildDropPartitionJob(dbInfo, tblInfo, partNames)
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.NoError(t, err)
	checkJobWithHistory(t, ctx, job.ID, nil, tblInfo)
	return job
}

func buildTruncatePartitionJob(dbInfo *model.DBInfo, tblInfo *model.TableInfo, pids []int64, newIDs []int64) (*model.Job, *model.TruncateTableArgs) {
	return &model.Job{
		Version:     model.GetJobVerInUse(),
		SchemaID:    dbInfo.ID,
		SchemaName:  dbInfo.Name.L,
		TableID:     tblInfo.ID,
		TableName:   tblInfo.Name.L,
		Type:        model.ActionTruncateTablePartition,
		SchemaState: model.StatePublic,
		BinlogInfo:  &model.HistoryInfo{},
	}, &model.TruncateTableArgs{OldPartitionIDs: pids, NewPartitionIDs: newIDs}
}

func testTruncatePartition(t *testing.T, ctx sessionctx.Context, d ddl.ExecutorForTest, dbInfo *model.DBInfo, tblInfo *model.TableInfo, pids []int64, newIDs []int64) *model.Job {
	job, args := buildTruncatePartitionJob(dbInfo, tblInfo, pids, newIDs)
	ctx.SetValue(sessionctx.QueryString, "skip")
	err := d.DoDDLJobWrapper(ctx, ddl.NewJobWrapperWithArgs(job, args, true))
	require.NoError(t, err)
	checkJobWithHistory(t, ctx, job.ID, nil, tblInfo)
	return job
}

func TestReorganizePartitionRollback(t *testing.T) {
	// See issue: https://github.com/pingcap/tidb/issues/42448
	store, do := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE `t1` (\n" +
		"    `id` bigint(20) NOT NULL AUTO_INCREMENT,\n" +
		"    `k` int(11) NOT NULL DEFAULT '0',\n" +
		"    `c` char(120) NOT NULL DEFAULT '',\n" +
		"    `pad` char(60) NOT NULL DEFAULT '',\n" +
		"    PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"    KEY `k_1` (`k`)\n" +
		"  ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\n" +
		"  PARTITION BY RANGE (`id`)\n" +
		"  (PARTITION `p0` VALUES LESS THAN (2000000),\n" +
		"   PARTITION `p1` VALUES LESS THAN (4000000),\n" +
		"   PARTITION `p2` VALUES LESS THAN (6000000),\n" +
		"   PARTITION `p3` VALUES LESS THAN (8000000),\n" +
		"   PARTITION `p4` VALUES LESS THAN (10000000),\n" +
		"   PARTITION `p5` VALUES LESS THAN (MAXVALUE))")
	tk.MustExec("insert into t1(k, c, pad) values (1, 'a', 'beijing'), (2, 'b', 'chengdu')")

	wait := make(chan struct{})
	defer close(wait)
	ddlDone := make(chan error)
	defer close(ddlDone)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionReorganizePartition && job.SchemaState == model.StateWriteReorganization {
			<-wait
			<-wait
		}
	})

	go func() {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		err := tk2.ExecToErr("alter table t1 reorganize partition p0, p1, p2, p3, p4 into( partition pnew values less than (10000000))")
		ddlDone <- err
	}()

	jobID := ""

	// wait DDL job reaches hook and then cancel
	select {
	case wait <- struct{}{}:
		rows := tk.MustQuery("admin show ddl jobs where JOB_TYPE='alter table reorganize partition'").Rows()
		require.Equal(t, 1, len(rows))
		jobID = rows[0][0].(string)
		tk.MustExec("admin cancel ddl jobs " + jobID)
	case <-time.After(time.Minute):
		require.FailNow(t, "timeout")
	}

	// continue to run DDL
	select {
	case wait <- struct{}{}:
	case <-time.After(time.Minute):
		require.FailNow(t, "timeout")
	}

	// wait ddl done
	select {
	case err := <-ddlDone:
		require.Error(t, err)
	case <-time.After(time.Minute):
		require.FailNow(t, "wait ddl cancelled timeout")
	}

	// check job rollback finished
	rows := tk.MustQuery("admin show ddl jobs where JOB_ID=" + jobID).Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, "rollback done", rows[0][len(rows[0])-2])

	// check table meta after rollback
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `id` bigint(20) NOT NULL AUTO_INCREMENT,\n" +
		"  `k` int(11) NOT NULL DEFAULT '0',\n" +
		"  `c` char(120) NOT NULL DEFAULT '',\n" +
		"  `pad` char(60) NOT NULL DEFAULT '',\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `k_1` (`k`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=5001\n" +
		"PARTITION BY RANGE (`id`)\n" +
		"(PARTITION `p0` VALUES LESS THAN (2000000),\n" +
		" PARTITION `p1` VALUES LESS THAN (4000000),\n" +
		" PARTITION `p2` VALUES LESS THAN (6000000),\n" +
		" PARTITION `p3` VALUES LESS THAN (8000000),\n" +
		" PARTITION `p4` VALUES LESS THAN (10000000),\n" +
		" PARTITION `p5` VALUES LESS THAN (MAXVALUE))"))
	tbl, err := do.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	require.NotNil(t, tbl.Meta().Partition)
	require.Nil(t, tbl.Meta().Partition.AddingDefinitions)
	require.Nil(t, tbl.Meta().Partition.DroppingDefinitions)

	// test then add index should success
	tk.MustExec("alter table t1 add index idx_kc (k, c)")
}

func TestUpdateDuringAddColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (c1 int, c2 int) partition by hash (c1) partitions 16")
	tk.MustExec("insert t1 values (1, 1), (2, 2)")
	tk.MustExec("create table t2 (c1 int, c2 int) partition by hash (c1) partitions 16")
	tk.MustExec("insert t2 values (1, 3), (2, 5)")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.SchemaState == model.StateWriteOnly {
			tk2.MustExec("update t1, t2 set t1.c1 = 8, t2.c2 = 10 where t1.c2 = t2.c1")
			tk2.MustQuery("select * from t1").Sort().Check(testkit.Rows("8 1", "8 2"))
			tk2.MustQuery("select * from t2").Sort().Check(testkit.Rows("1 10", "2 10"))
		}
	})

	tk.MustExec("alter table t1 add column c3 bigint default 9")

	tk.MustQuery("select * from t1").Sort().Check(testkit.Rows("8 1 9", "8 2 9"))
}

func TestExchangePartitionMultiColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (a1 int(11) not null,a2 int(11) not null,a3 date default null, primary key (`a1`,`a2`)) partition by range columns(`a1`,`a2`)(partition `p10` values less than (10,10),partition `p20` values less than (20,20),partition `pmax` values less than (maxvalue,maxvalue))")
	tk.MustExec(`insert into t values(5,10,null),(10,4,null)`)
	tk.MustExec("CREATE TABLE t_np (a1 int(11) not null,a2 int(11) not null,a3 date default null, primary key (`a1`,`a2`))")
	tk.MustExec(`insert into t_np values(10,4,null),(4,10,null)`)
	tk.MustExec(`alter table t exchange partition p10 with table t_np`)
}

func TestExchangePartitionRecovery(t *testing.T) {
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })

	const prefix = "github.com/pingcap/tidb/pkg/ddl/"
	t.Run("initial missing partitioned database", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create database other")
		tk.MustExec("create table pt (id int) partition by hash (id) partitions 2")
		tk.MustExec("create table other.nt (id int)")
		injected := false
		testfailpoint.EnableCall(t, prefix+"afterExchangeGetDatabase", func(job *model.Job, dbID int64, db **model.DBInfo, _ *error) {
			if job.SchemaState == model.StateNone && dbID != job.SchemaID && !injected {
				injected = true
				*db = nil
			}
		})
		tk.MustGetErrCode("alter table pt exchange partition p0 with table other.nt", errno.ErrBadDB)
		job := latestHistoryJobByType(t, tk, model.ActionExchangeTablePartition)
		require.Equal(t, model.JobStateCancelled, job.State)
		require.Equal(t, model.StateNone, job.SchemaState)
		require.Nil(t, external.GetTableByName(t, tk, "other", "nt").Meta().ExchangePartitionInfo)
	})

	for _, tc := range []struct {
		name          string
		failDB        string
		readFailures  int64
		cancelVersion model.JobVersion
		legacyCancel  bool
		withChecks    bool
		wantErr       int
	}{
		{name: "retry nonpartitioned database", failDB: "nt", readFailures: 1},
		{name: "retry partitioned database", failDB: "pt", readFailures: 1},
		{name: "retry missing nonpartitioned database", failDB: "missing", readFailures: 1},
		{name: "repeat cancel after read error limit", failDB: "pt", readFailures: 2, cancelVersion: model.JobVersion2, wantErr: errno.ErrTxnRetryable},
		{name: "validation without checks", wantErr: errno.ErrRowDoesNotMatchPartition},
		{name: "cancel without checks", cancelVersion: model.JobVersion2, wantErr: errno.ErrCancelledDDLJob},
		{name: "cancel with checks V1", cancelVersion: model.JobVersion1, withChecks: true, wantErr: errno.ErrCancelledDDLJob},
		{name: "cancel with checks V2 after read failure", failDB: "pt", readFailures: 1, cancelVersion: model.JobVersion2, withChecks: true, wantErr: errno.ErrCancelledDDLJob},
		{name: "legacy cancel after read failure", failDB: "nt", readFailures: 1, legacyCancel: true, wantErr: errno.ErrCancelledDDLJob},
		{name: "legacy cancel after precheck failure", failDB: "precheck", readFailures: 1, legacyCancel: true, wantErr: errno.ErrCancelledDDLJob},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create database other")
			withDDLErrorCountLimit(t, tk, 1)
			check := ""
			if tc.withChecks {
				tk.MustExec("set global tidb_enable_check_constraint = 1")
				t.Cleanup(func() { tk.MustExec("set global tidb_enable_check_constraint = default") })
				check = ", check (id > 0)"
			}
			tk.MustExec("create table pt (id int primary key" + check + ") partition by range (id) (partition p0 values less than (10), partition p1 values less than (20))")
			tk.MustExec("create table other.nt (id int primary key" + check + ")")
			tk.MustExec("insert into pt values (1), (11)")
			ntRow := "2"
			if tc.wantErr == errno.ErrRowDoesNotMatchPartition {
				ntRow = "12"
			}
			tk.MustExec("insert into other.nt values (" + ntRow + ")")
			pt := external.GetTableByName(t, tk, "test", "pt").Meta()
			nt := external.GetTableByName(t, tk, "other", "nt").Meta()
			ptDB, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
			require.True(t, ok)
			ntDB, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("other"))
			require.True(t, ok)
			var cancelHook *cancelOnceHook
			if tc.cancelVersion != 0 {
				defer model.SetJobVerInUse(model.GetJobVerInUse())
				model.SetJobVerInUse(tc.cancelVersion)
				cancelHook = newCancelJobHook(t, store, func(job *model.Job) bool {
					return job.ErrorCount == tc.readFailures
				})
			}

			var readFailures int64
			testfailpoint.EnableCall(t, prefix+"afterSchemaReadOnlyPrecheckRead", func(job *model.Job, err *error) {
				if tc.failDB == "precheck" && job.Type == model.ActionExchangeTablePartition && readFailures == 0 {
					readFailures++
					*err = kv.ErrTxnRetryable.GenWithStackByArgs("schema precheck")
				}
			})
			testfailpoint.EnableCall(t, prefix+"afterExchangeGetDatabase", func(job *model.Job, dbID int64, db **model.DBInfo, err *error) {
				assert.False(t, job.IsCancelling() || job.IsRollingback(), "cleanup must bypass forward database reads")
				// A missing nonpartitioned database must stop this attempt before validation.
				if tc.failDB == "missing" && dbID == ptDB.ID && readFailures == 1 && job.ErrorCount == 0 {
					assert.Fail(t, "continued after missing database")
					*err = errors.New("continued after missing database")
					return
				}
				if job.SchemaState != model.StateWriteOnly || readFailures >= tc.readFailures {
					return
				}
				if tc.failDB == "missing" && dbID == ntDB.ID {
					readFailures++
					*db = nil
				} else if (tc.failDB == "nt" && dbID == ntDB.ID) || (tc.failDB == "pt" && dbID == ptDB.ID) {
					readFailures++
					*err = kv.ErrTxnRetryable.GenWithStackByArgs("exchange database read")
				}
			})

			var jobID, writeVersion int64
			var rawArgs string
			var cancelling, resigned, cleanupFailed, cleanupRetried bool
			testfailpoint.EnableCall(t, prefix+"beforeTransitOneJobStep", func(jobW *model.JobW) {
				job := jobW.Job
				if job.Type != model.ActionExchangeTablePartition || job.SchemaState != model.StateWriteOnly {
					return
				}
				if jobID == 0 {
					jobID, writeVersion, rawArgs = job.ID, job.LastSchemaVersion, string(job.RawArgs)
				} else {
					assert.Equal(t, jobID, job.ID)
					assert.Equal(t, rawArgs, string(job.RawArgs))
				}
				// Every retry, including after owner handoff, must see the same write restrictions.
				reader := meta.NewReader(store.GetSnapshot(kv.MaxVersion))
				version, err := reader.GetSchemaVersionWithNonEmptyDiff()
				assert.NoError(t, err)
				assert.Equal(t, writeVersion, version)
				current, err := reader.GetTable(ntDB.ID, nt.ID)
				if assert.NoError(t, err) && assert.NotNil(t, current) {
					assert.NotNil(t, current.ExchangePartitionInfo)
				}
				if tc.withChecks {
					current, err = reader.GetTable(ptDB.ID, pt.ID)
					if assert.NoError(t, err) && assert.NotNil(t, current) {
						assert.NotNil(t, current.ExchangePartitionInfo)
						assert.Equal(t, model.StateWriteOnly, current.Partition.DDLState)
						assert.Equal(t, model.ActionExchangeTablePartition, current.Partition.DDLAction)
					}
				}
				if cancelHook != nil {
					assert.Equal(t, tc.cancelVersion, job.Version)
					cancelHook.OnJobUpdated(job)
				}
				switch {
				case job.IsCancelling():
					cancelling = true
					if assert.NotNil(t, job.Error) {
						assert.Equal(t, tc.wantErr, int(job.Error.Code()))
					}
					if !cleanupFailed {
						assert.Equal(t, tc.readFailures, job.ErrorCount)
						return
					}
					assert.Equal(t, tc.readFailures+1, job.ErrorCount)
					if !resigned {
						resigned = true
						owner := dom.DDL().OwnerManager()
						assert.NoError(t, owner.ResignOwner(context.Background()))
						assert.Eventually(t, func() bool { return !owner.IsOwner() }, 5*time.Second, time.Millisecond)
					} else {
						cleanupRetried = true
					}
				case job.IsRollingback():
					// Older owners may leave write restrictions in place if cancellation persists Rollingback.
					assert.Equal(t, errno.ErrRowDoesNotMatchPartition, tc.wantErr)
					if assert.NotNil(t, job.Error) {
						assert.Equal(t, tc.wantErr, int(job.Error.Code()))
					}
					if cleanupFailed {
						cleanupRetried = true
						assert.Equal(t, tc.readFailures+2, job.ErrorCount)
					} else {
						assert.Equal(t, tc.readFailures+1, job.ErrorCount)
					}
				default:
					assert.Equal(t, readFailures, job.ErrorCount)
					if tc.legacyCancel && job.ErrorCount == tc.readFailures {
						// Older ADMIN CANCEL writers only changed these two fields.
						job.State = model.JobStateCancelling
						job.AdminOperator = model.AdminCommandByEndUser
					}
				}
			})
			testfailpoint.EnableCall(t, prefix+"beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
				if job.Type == model.ActionExchangeTablePartition && job.IsRollbackDone() && !cleanupFailed && dom.DDL().OwnerManager().IsOwner() {
					cleanupFailed = true
					*err = errors.New("exchange cleanup failed")
				}
			})

			const exchange = "alter table pt exchange partition p0 with table other.nt"
			if tc.wantErr == 0 {
				tk.MustExec(exchange)
			} else {
				tk.MustGetErrCode(exchange, tc.wantErr)
			}
			if cancelHook != nil {
				cancelHook.MustCancelDone(t)
			}
			require.NotEmpty(t, rawArgs)
			require.Equal(t, tc.readFailures, readFailures)
			history, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
			require.NoError(t, err)
			require.NotNil(t, history)
			afterPT := external.GetTableByName(t, tk, "test", "pt").Meta()
			afterNT := external.GetTableByName(t, tk, "other", "nt").Meta()
			require.Nil(t, afterNT.ExchangePartitionInfo)
			require.Nil(t, afterPT.ExchangePartitionInfo)
			require.Equal(t, model.StateNone, afterPT.Partition.DDLState)
			require.Equal(t, model.ActionNone, afterPT.Partition.DDLAction)
			require.Equal(t, pt.ID, afterPT.ID)
			require.Equal(t, pt.Partition.Definitions[1].ID, afterPT.Partition.Definitions[1].ID)
			if tc.wantErr == 0 {
				require.Equal(t, model.JobStateSynced, history.State)
				require.Equal(t, tc.readFailures, history.ErrorCount)
				require.Equal(t, nt.ID, afterPT.Partition.Definitions[0].ID)
				require.Equal(t, pt.Partition.Definitions[0].ID, afterNT.ID)
				tk.MustQuery("select * from pt order by id").Check(testkit.Rows("2", "11"))
				tk.MustQuery("select * from other.nt").Check(testkit.Rows("1"))
				return
			}

			require.Equal(t, tc.wantErr != errno.ErrRowDoesNotMatchPartition, cancelling)
			require.Equal(t, cancelling, resigned)
			require.True(t, cleanupRetried)
			require.Equal(t, model.JobStateRollbackDone, history.State)
			require.Equal(t, model.StatePublic, history.SchemaState)
			require.Greater(t, history.LastSchemaVersion, writeVersion)
			require.Equal(t, tc.readFailures+2, history.ErrorCount)
			require.NotNil(t, history.Error)
			require.Equal(t, tc.wantErr, int(history.Error.Code()))
			require.Equal(t, nt.ID, afterNT.ID)
			require.Equal(t, pt.Partition.Definitions[0].ID, afterPT.Partition.Definitions[0].ID)
			tk.MustQuery("select * from pt order by id").Check(testkit.Rows("1", "11"))
			tk.MustQuery("select * from other.nt").Check(testkit.Rows(ntRow))
			tk.MustExec("insert into other.nt values (15)")
			tk.MustExec("insert into pt values (3)")
			diff, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetSchemaDiff(history.LastSchemaVersion)
			require.NoError(t, err)
			require.NotNil(t, diff)
			require.Equal(t, ntDB.ID, diff.SchemaID)
			require.Equal(t, nt.ID, diff.TableID)
			require.Equal(t, nt.ID, diff.OldTableID)
			if tc.withChecks {
				require.NotEmpty(t, diff.AffectedOpts)
				require.Equal(t, pt.ID, diff.AffectedOpts[0].TableID)
				require.Equal(t, ptDB.ID, diff.AffectedOpts[0].OldSchemaID)
			}
		})
	}
}
