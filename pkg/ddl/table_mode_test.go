// Copyright 2025 PingCAP, Inc.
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
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/testutil"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func getClonedTableInfoFromDomain(
	t *testing.T,
	dbName string,
	tableName string,
	dom *domain.Domain,
) *model.TableInfo {
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr(tableName))
	require.NoError(t, err)
	return tbl.Meta().Clone()
}

func checkErrorCode(t *testing.T, err error, expected int) {
	originErr := errors.Cause(err)
	tErr, ok := originErr.(*terror.Error)
	require.True(t, ok)
	sqlErr := terror.ToSQLError(tErr)
	require.Equal(t, expected, int(sqlErr.Code))
}

func addRunningImport(tk *testkit.TestKit, tbl *model.TableInfo, id int64) {
	tk.MustExec(`insert into mysql.tidb_import_jobs
		(id, table_schema, table_name, table_id, created_by, parameters, source_file_size, status, step)
		values (?, 'test', ?, ?, 'root', '{}', 123, 'running', 'global-sorting')`, id, tbl.Name.O, tbl.ID)
}

func TestImportReplicaStaleDDL(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	for _, partition := range []string{"", "partition by hash (id) partitions 2"} {
		tk.MustExec("create table t(id int) " + partition)
		tk.MustExec("alter table t set tiflash replica 1 location labels 'zone'")
		current := func() *model.TableInfo { return getClonedTableInfoFromDomain(t, "test", "t", dom) }
		tbl := current()
		addRunningImport(tk, tbl, 42)
		addRunningImport(tk, tbl, 3)
		var polls []ddl.TiFlashReplicaStatus
		ddl.LoadTiFlashReplicaInfo(tbl, &polls)
		target := model.AlterTableModeTarget{
			SchemaID: db.ID, SchemaName: db.Name, TableID: tbl.ID, TableName: tbl.Name,
			TargetMode: model.TableModeImport, ImportJobID: 42,
		}
		apply := func(action model.ActionType, args model.JobArgs) error {
			job := &model.Job{
				Version: model.JobVersion2, Type: action, SchemaID: db.ID, TableID: tbl.ID,
				SchemaName: db.Name.L, TableName: tbl.Name.L, BinlogInfo: &model.HistoryInfo{},
			}
			tk.Session().SetValue(sessionctx.QueryString, "skip")
			return dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), ddl.NewJobWrapperWithArgs(job, args, true))
		}
		require.NoError(t, dom.AlterTableMode(context.Background(), target))
		saved := current()
		copyInfo := saved.Clone()
		copyInfo.SuspendedTiFlashReplica.LocationLabels[0] = "rack"
		assert.Equal(t, "zone", saved.SuspendedTiFlashReplica.LocationLabels[0])
		require.Error(t, apply(model.ActionSetTiFlashReplica, &model.SetTiFlashReplicaArgs{
			TiflashReplica: ast.TiFlashReplicaSpec{Count: 1},
		}))
		if partition == "" {
			ids, err := genGlobalIDs(store, 1)
			require.NoError(t, err)
			require.Error(t, apply(model.ActionTruncateTable, &model.TruncateTableArgs{NewTableID: ids[0]}))
			require.Equal(t, tbl.ID, current().ID)
		}
		target.TargetMode = model.TableModeNormal
		require.NoError(t, dom.AlterTableMode(context.Background(), target))
		for _, poll := range polls {
			require.ErrorContains(t, apply(model.ActionUpdateTiFlashReplicaStatus, &model.UpdateTiFlashReplicaStatusArgs{
				PhysicalID: poll.ID, Available: true, ReplicaGeneration: poll.ReplicaGeneration,
			}), "stale TiFlash replica status")
			require.False(t, current().TiFlashReplica.Available)
			require.Empty(t, current().TiFlashReplica.AvailablePartitionIDs)
		}
		for _, poll := range polls {
			require.NoError(t, dom.DDLExecutor().UpdateTableReplicaInfo(tk.Session(), poll.ID, true))
		}
		require.True(t, current().TiFlashReplica.Available)
		// A subsequent import can have a lower auto-increment ID. Replaying
		// the previous cleanup must not release it.
		next := target
		next.ImportJobID = 3
		next.ReplicaGeneration = current().TiFlashReplicaGeneration
		next.TargetMode = model.TableModeImport
		require.NoError(t, dom.AlterTableMode(context.Background(), next))
		require.NoError(t, dom.AlterTableMode(context.Background(), target))
		require.Equal(t, next.ImportJobID, current().SuspendedTiFlashReplica.JobID)
		next.TargetMode = model.TableModeNormal
		require.NoError(t, dom.AlterTableMode(context.Background(), next))
		target.TargetMode = model.TableModeImport
		require.ErrorContains(t, dom.AlterTableMode(context.Background(), target), "stale TiFlash suspension")
		tk.MustExec("drop table t")
		tk.MustExec("delete from mysql.tidb_import_jobs where id in (3,42)")
	}
}

func TestImportReplicaDDLDeadline(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int)")
	tk.MustExec("alter table t set tiflash replica 1")
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	current := func() *model.TableInfo { return getClonedTableInfoFromDomain(t, "test", "t", dom) }
	tbl := current()
	target := model.AlterTableModeTarget{
		SchemaID: db.ID, SchemaName: db.Name, TableID: tbl.ID, TableName: tbl.Name,
		TargetMode: model.TableModeImport, ImportJobID: 1,
	}
	addRunningImport(tk, tbl, 1)
	// The client can stop waiting while the owner still has the durable DDL.
	block := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(block) })
	defer unblock()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs", func() { <-block })
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- dom.AlterTableMode(ctx, target) }()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("local DDL wait ignored the deadline")
	}
	unblock()
	target.TargetMode = model.TableModeNormal
	require.NoError(t, dom.AlterTableMode(context.Background(), target))
	require.Equal(t, model.TableModeNormal, current().Mode)
	require.NotNil(t, current().TiFlashReplica)
	require.Nil(t, current().SuspendedTiFlashReplica)
}

func TestTableModeBasic(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	de := domain.DDLExecutor()
	tk := testkit.NewTestKit(t, store)

	ctx := testkit.NewTestKit(t, store).Session()

	// init test
	tk.MustExec("use test")
	tk.MustExec("create table t1(id int, c1 int, c2 int, index idx1(c1))")
	tk.MustExec("create table t2(id int, c1 int, c2 int, index idx1(c1))")
	tk.MustExec("create table t3(id int, pid INT, INDEX idx_pid (pid),FOREIGN KEY fk_1 (pid) REFERENCES t1(c1) ON UPDATE SET NULL)")

	// For testing create foreign key table as ModeImport
	tblInfo := getClonedTableInfoFromDomain(t, "test", "t3", domain)
	tblInfo.Name = ast.NewCIStr("t1_foreign_key")
	tblInfo.Mode = model.TableModeImport
	err := de.CreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), tblInfo, nil, ddl.WithOnExist(ddl.OnExistIgnore))
	require.NoError(t, err)
	dbInfo, ok := domain.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	testutil.CheckTableMode(t, store, dbInfo, tblInfo, model.TableModeImport)
	// not allow delete foreign key constraint
	tk.MustGetErrCode("ALTER TABLE t1_foreign_key DROP FOREIGN KEY fk_1", errno.ErrProtectedTableMode)

	// For testing create table as ModeRestore
	tblInfo = getClonedTableInfoFromDomain(t, "test", "t1", domain)
	tblInfo.Name = ast.NewCIStr("t1_restore_import")
	tblInfo.Mode = model.TableModeRestore
	err = de.CreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), tblInfo, nil, ddl.WithOnExist(ddl.OnExistIgnore))
	require.NoError(t, err)
	dbInfo, ok = domain.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	testutil.CheckTableMode(t, store, dbInfo, tblInfo, model.TableModeRestore)

	// For testing accessing table metadata is allowed when table is in ModeRestore
	tk.MustExec("show create table t1_restore_import")
	tk.MustExec("show table status where Name = 't1_restore_import'")
	tk.MustExec("show columns from t1_restore_import")
	tk.MustExec("show create table t1_restore_import")
	tk.MustExec("show table status where Name = 't1_restore_import'")
	tk.MustExec("show index from t1_restore_import")
	tk.MustExec("describe t1_restore_import")
	tk.MustExec("create table t1_restore_import_2 like t1_restore_import")
	likedTblInfo := getClonedTableInfoFromDomain(t, "test", "t1_restore_import_2", domain)
	testutil.CheckTableMode(t, store, dbInfo, likedTblInfo, model.TableModeNormal)
	tk.MustExec("insert into t1_restore_import_2 values(1, 1, 1)")
	tk.MustQuery("select * from t1_restore_import_2").Check(testkit.Rows("1 1 1"))
	tk.MustExec("drop table t1_restore_import_2")

	tk.MustExec("create view t1_restore_import_view as select * from t1_restore_import")
	tk.MustExec("create view t1_restore_import_nested_view as select * from t1_restore_import_view")
	tk.MustExec("show create view t1_restore_import_view")
	tk.MustExec("show columns from t1_restore_import_view")
	tk.MustExec("describe t1_restore_import_view")
	tk.MustGetErrCode("select * from t1_restore_import_view", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("select * from t1_restore_import_nested_view", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("explain select * from t1_restore_import_view", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("desc select * from t1_restore_import_view", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("insert into t2 select * from t1_restore_import_view", errno.ErrProtectedTableMode)
	tk.MustExec("prepare stmt_view from 'select * from t1_restore_import_view where c1 = ?'")
	tk.MustExec("set @v = 1")
	tk.MustGetErrCode("execute stmt_view using @v", errno.ErrProtectedTableMode)
	tk.MustExec("deallocate prepare stmt_view")

	tk.MustExec("create table foreign_key_child(id int primary key, pid INT, INDEX idx_pid (pid),FOREIGN KEY (pid) REFERENCES t1_restore_import(c1) ON DELETE CASCADE)")
	tk.MustGetErrCode("insert into foreign_key_child values(1, 1)", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("update foreign_key_child set pid = 2 where id = 1", errno.ErrProtectedTableMode)
	tk.MustExec("drop table foreign_key_child")

	// Verify fast-plan PointGet and BatchPointGet on PK/UK tables in ModeImport/ModeRestore.
	tk.MustExec("create table t_pk_src(id int primary key, u int unique, v int)")
	pkTblInfo := getClonedTableInfoFromDomain(t, "test", "t_pk_src", domain)
	pkTblInfo.Name = ast.NewCIStr("t_pk_protected")
	pkTblInfo.Mode = model.TableModeImport
	require.NoError(t, de.CreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), pkTblInfo, nil, ddl.WithOnExist(ddl.OnExistIgnore)))
	tk.MustExec("create table t_pk_like like t_pk_protected")
	likedPKInfo := getClonedTableInfoFromDomain(t, "test", "t_pk_like", domain)
	testutil.CheckTableMode(t, store, dbInfo, likedPKInfo, model.TableModeNormal)
	tk.MustExec("insert into t_pk_like values(1, 10, 100)")
	tk.MustQuery("select * from t_pk_like where id = 1").Check(testkit.Rows("1 10 100"))
	tk.MustExec("drop table t_pk_like")
	for _, stmt := range []string{
		"select * from t_pk_protected where id = 1",
		"select * from t_pk_protected where id in (1, 2)",
		"select * from t_pk_protected where u = 10",
		"explain select * from t_pk_protected where id = 1",
		"update t_pk_protected set v = 200 where id = 1",
		"update t_pk_protected set v = 200 where id in (1, 2)",
		"delete from t_pk_protected where id = 1",
		"delete from t_pk_protected where id in (1, 2)",
	} {
		tk.MustGetErrCode(stmt, errno.ErrProtectedTableMode)
	}

	// Verify out-of-place materialized view refresh, shadow creation, and cutover
	// reject a materialized view that is not in TableModeNormal.
	tk.MustExec("set tidb_mview_enable = on")
	tk.MustExec("create table t_mv_base(a int not null, b int not null)")
	tk.MustExec("insert into t_mv_base values(1, 10)")
	tk.MustExec("create materialized view log on t_mv_base(a, b)")
	tk.MustExec("create materialized view mv_mode_protected(a, s, cnt) as select a, sum(b), count(1) from t_mv_base group by a")
	mvTblInfo := getClonedTableInfoFromDomain(t, "test", "mv_mode_protected", domain)
	testutil.SetTableMode(ctx, t, store, de, dbInfo, mvTblInfo, model.TableModeImport)
	tk.MustGetErrCode("refresh materialized view mv_mode_protected complete out of place", errno.ErrProtectedTableMode)
	shadowBlocked, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: ast.NewCIStr("__mv_shadow_blocked")}, mvTblInfo, &ast.CreateTableStmt{})
	require.NoError(t, err)
	shadowBlocked.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mvTblInfo.ID}
	err = de.CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowBlocked)
	require.ErrorContains(t, err, "is in mode Import")

	// Also submit the shadow-table job directly to exercise the DDL worker guard.
	shadowWorkerName := ast.NewCIStr("__mv_shadow_worker_blocked")
	shadowWorkerTbl, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: shadowWorkerName}, mvTblInfo, &ast.CreateTableStmt{})
	require.NoError(t, err)
	shadowWorkerTbl.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mvTblInfo.ID}
	shadowWorkerJob := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableName:  shadowWorkerName.L,
		Type:       model.ActionCreateMaterializedViewShadow,
		BinlogInfo: &model.HistoryInfo{},
	}
	tk.Session().SetValue(sessionctx.QueryString, "REFRESH MATERIALIZED VIEW test.mv_mode_protected COMPLETE OUT OF PLACE")
	err = de.(ddl.ExecutorForTest).DoDDLJobWrapper(
		tk.Session(),
		ddl.NewJobWrapperWithArgs(shadowWorkerJob, &model.CreateTableArgs{TableInfo: shadowWorkerTbl}, false),
	)
	require.ErrorContains(t, err, "is in mode Import")
	require.False(t, domain.InfoSchema().TableExists(dbInfo.Name, shadowWorkerName))

	// Also verify cutover is rejected if the MV transitions out of Normal after the shadow table exists.
	testutil.SetTableMode(ctx, t, store, de, dbInfo, mvTblInfo, model.TableModeNormal)
	mvTblInfo = getClonedTableInfoFromDomain(t, "test", "mv_mode_protected", domain)
	shadowForCutoverName := ast.NewCIStr("__mv_shadow_cutover_blocked")
	shadowForCutover, err := ddl.BuildTableInfoWithLike(ast.Ident{Name: shadowForCutoverName}, mvTblInfo, &ast.CreateTableStmt{})
	require.NoError(t, err)
	shadowForCutover.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mvTblInfo.ID}
	require.NoError(t, de.CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowForCutover))
	shadowCreatedInfo := getClonedTableInfoFromDomain(t, "test", shadowForCutoverName.O, domain)
	testutil.SetTableMode(ctx, t, store, de, dbInfo, mvTblInfo, model.TableModeImport)
	mvImportInfo := getClonedTableInfoFromDomain(t, "test", "mv_mode_protected", domain)
	mvRev := mvImportInfo.Revision
	err = de.RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, mvImportInfo.Name, mvImportInfo.ID, shadowCreatedInfo.ID,
		1, nil, &mvRev, 0, true, nil, false,
	)
	require.ErrorContains(t, err, "is in mode Import")
	// Also submit the cutover job directly to exercise the DDL worker guard.
	cutoverWorkerJob := &model.Job{
		Version:    model.GetJobVerInUse(),
		SchemaID:   dbInfo.ID,
		TableID:    mvImportInfo.ID,
		SchemaName: dbInfo.Name.L,
		TableName:  mvImportInfo.Name.L,
		Type:       model.ActionMViewRefreshOutOfPlaceCutover,
		BinlogInfo: &model.HistoryInfo{},
	}
	cutoverWorkerArgs := &model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs{
		OldMViewID:                     mvImportInfo.ID,
		ShadowTableID:                  shadowCreatedInfo.ID,
		BuildReadTSO:                   1,
		ExpectedOldMViewRevision:       &mvRev,
		ExpectedLastSuccessReadTSONull: true,
	}
	tk.Session().SetValue(sessionctx.QueryString, "REFRESH MATERIALIZED VIEW test.mv_mode_protected COMPLETE OUT OF PLACE")
	err = de.(ddl.ExecutorForTest).DoDDLJobWrapper(
		tk.Session(),
		ddl.NewJobWrapperWithArgs(cutoverWorkerJob, cutoverWorkerArgs, false),
	)
	require.ErrorContains(t, err, "is in mode Import")
	mvAfterCutoverAttempt := getClonedTableInfoFromDomain(t, "test", "mv_mode_protected", domain)
	require.Equal(t, mvImportInfo.ID, mvAfterCutoverAttempt.ID)
	require.True(t, domain.InfoSchema().TableExists(dbInfo.Name, shadowForCutoverName))
	testutil.CheckTableMode(t, store, dbInfo, mvImportInfo, model.TableModeImport)
	require.NoError(t, de.DropMaterializedViewShadowTable(tk.Session(), dbInfo.Name, shadowForCutoverName))
	testutil.SetTableMode(ctx, t, store, de, dbInfo, mvImportInfo, model.TableModeNormal)
	tk.MustExec("drop materialized view mv_mode_protected")
	tk.MustExec("drop materialized view log on t_mv_base")
	tk.MustExec("drop table t_mv_base")
	// special case allow admin checksum table for import into
	tk.MustExec("admin checksum table t1_restore_import;")

	// For testing below stmt is not allowed when table is in ModeImport/ModeRestore
	// DMLs
	tk.MustGetErrCode("select * from t1_restore_import", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("explain select * from t1_restore_import", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("desc select * from t1_restore_import", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("insert into t1_restore_import values(1, 1, 1)", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("replace into t1_restore_import values(1,1,1)", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("update t1_restore_import set id = 2 where id = 1", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("delete from t1_restore_import where id = 2", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("truncate table t1_restore_import", errno.ErrProtectedTableMode)
	// DDLs
	tk.MustGetErrCode("drop table t1_restore_import", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import rename to t1_new", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("rename table t1_restore_import to t1_new", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("rename table t1_restore_import to t1_new, t2 to t2_new", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import modify column c2 bigint", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import add column c3 int", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import drop column c2", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import drop index idx1", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import add index idx2(c2)", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import partition by range(id) (partition p0 values less than (100))", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import comment='new comment'", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import convert to character set utf8mb4", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import rename column c1 to c1_new", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import alter column c1 set default 100", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("alter table t1_restore_import add foreign key fk_1 (c2) REFERENCES t1(c1) ON UPDATE SET NULL ", errno.ErrProtectedTableMode)
	// Transaction related operations
	tk.MustExec("begin")
	tk.MustGetErrCode("insert into t1_restore_import values(1,1,1)", errno.ErrProtectedTableMode)
	tk.MustExec("rollback")

	// For testing AlterTable ModeRestore -> ModeImport is not allowed
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeImport)
	require.ErrorContains(t, err, "Invalid mode set from (or by default) Restore to Import for table t1_restore_import")

	// For testing AlterTableMode ModeRestore -> ModeNormal
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeNormal)
	require.NoError(t, err)

	// For testing AlterTableMode ModeNormal -> ModeRestore
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeRestore)
	require.NoError(t, err)
	// For testing AlterTableMode ModeRestore -> ModeRestore
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeRestore)
	require.NoError(t, err)

	// For testing an exist table with ModeImport is not allowed recreate with ModeRestore from BR
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeNormal)
	require.NoError(t, err)
	err = testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeImport)
	require.NoError(t, err)
	tblInfo.Mode = model.TableModeRestore
	err = de.CreateTableWithInfo(tk.Session(), ast.NewCIStr("test"), tblInfo, nil, ddl.WithOnExist(ddl.OnExistIgnore))
	require.ErrorContains(t, err, "Invalid mode set from (or by default) Import to Restore for table t1_restore_import")

	// For testing batch create tables with info
	var tblInfo1, tblInfo2, tblInfo3 *model.TableInfo
	tblInfo1 = getClonedTableInfoFromDomain(t, "test", "t1", domain)
	tblInfo1.Name = ast.NewCIStr("t1_1")
	tblInfo1.Mode = model.TableModeNormal
	tblInfo2 = getClonedTableInfoFromDomain(t, "test", "t1", domain)
	tblInfo2.Name = ast.NewCIStr("t1_2")
	tblInfo2.Mode = model.TableModeImport
	tblInfo3 = getClonedTableInfoFromDomain(t, "test", "t1", domain)
	tblInfo3.Name = ast.NewCIStr("t1_3")
	tblInfo3.Mode = model.TableModeRestore
	err = de.BatchCreateTableWithInfo(
		ctx,
		ast.NewCIStr("test"),
		[]*model.TableInfo{tblInfo1, tblInfo2, tblInfo3},
		ddl.WithOnExist(ddl.OnExistIgnore),
	)
	require.NoError(t, err)
	testutil.CheckTableMode(t, store, dbInfo, tblInfo1, model.TableModeNormal)
	testutil.CheckTableMode(t, store, dbInfo, tblInfo2, model.TableModeImport)
	testutil.CheckTableMode(t, store, dbInfo, tblInfo3, model.TableModeRestore)
}

func TestTableModeConcurrent(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	de := domain.DDLExecutor()
	tk := testkit.NewTestKit(t, store)
	ctx := testkit.NewTestKit(t, store).Session()

	tk.MustExec("use test")
	tk.MustExec("create table t1(id int)")
	dbInfo, ok := domain.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)

	// Concurrency test1: concurrently alter t1 to ModeImport, expecting one success, one failure.
	t1Infos := []*model.TableInfo{
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
	}
	var wg sync.WaitGroup
	wg.Add(len(t1Infos))
	errs := make(chan error, len(t1Infos))
	for _, info := range t1Infos {
		go func(info *model.TableInfo) {
			defer wg.Done()
			errs <- testutil.SetTableMode(ctx, t, store, de, dbInfo, info, model.TableModeImport)
		}(info)
	}
	wg.Wait()
	close(errs)
	var successCount int
	var failedErr error
	for e := range errs {
		if e == nil {
			successCount++
		} else {
			failedErr = e
		}
	}
	require.Equal(t, 2, successCount)
	require.Nil(t, failedErr)
	testutil.CheckTableMode(t, store, dbInfo, t1Infos[0], model.TableModeImport)

	// Concurrency test2: concurrently alter t1 to ModeNormal, expecting both success.
	t1NormalInfos := []*model.TableInfo{
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
	}
	var wg2 sync.WaitGroup
	wg2.Add(len(t1NormalInfos))
	errs2 := make(chan error, len(t1NormalInfos))
	for _, info := range t1NormalInfos {
		go func(info *model.TableInfo) {
			defer wg2.Done()

			errs2 <- testutil.SetTableMode(ctx, t, store, de, dbInfo, info, model.TableModeNormal)
		}(info)
	}
	wg2.Wait()
	close(errs2)
	for e := range errs2 {
		require.NoError(t, e)
	}
	testutil.CheckTableMode(t, store, dbInfo, t1NormalInfos[0], model.TableModeNormal)

	// Concurrency test3: concurrently alter t1 to ModeRestore, expecting both success.
	t1Infos = []*model.TableInfo{
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
		getClonedTableInfoFromDomain(t, "test", "t1", domain),
	}
	var wg3 sync.WaitGroup
	wg3.Add(len(t1Infos))
	errs = make(chan error, len(t1Infos))
	for _, info := range t1Infos {
		go func(info *model.TableInfo) {
			defer wg3.Done()
			errs <- testutil.SetTableMode(ctx, t, store, de, dbInfo, info, model.TableModeRestore)
		}(info)
	}
	wg3.Wait()
	close(errs)
	successCount = 0
	failedErr = nil
	for e := range errs {
		if e == nil {
			successCount++
		} else {
			failedErr = e
		}
	}
	require.Equal(t, 2, successCount)
	require.Nil(t, failedErr)
	testutil.CheckTableMode(t, store, dbInfo, t1Infos[0], model.TableModeRestore)

	// Concurrency test4: concurrently alter t1 to ModeRestore and ModeImport, expecting one success, one failure.
	modes := []model.TableMode{
		model.TableModeRestore,
		model.TableModeImport,
	}
	clones := make([]*model.TableInfo, len(modes))
	for i := range modes {
		clones[i] = getClonedTableInfoFromDomain(t, "test", "t1", domain)
	}
	var wg4 sync.WaitGroup
	wg4.Add(len(modes))
	errs = make(chan error, len(modes))
	for i, mode := range modes {
		go func(clone *model.TableInfo, m model.TableMode) {
			defer wg4.Done()
			errs <- testutil.SetTableMode(ctx, t, store, de, dbInfo, clone, m)
		}(clones[i], mode)
	}
	wg4.Wait()
	close(errs)
	var successCount3 int
	var failedErr3 error
	for e := range errs {
		if e == nil {
			successCount3++
		} else {
			failedErr3 = e
		}
	}
	require.Equal(t, 1, successCount3)
	require.NotNil(t, failedErr3)
	checkErrorCode(t, failedErr3, errno.ErrInvalidTableModeSet)
}

// TestTableModeWithRefreshMeta tests update table meta by txn(exchange partition ID),
// after RefreshMeta can modify TableMode.
func TestTableModeWithRefreshMeta(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	de := domain.DDLExecutor()
	tk := testkit.NewTestKit(t, store)
	sctx := testkit.NewTestKit(t, store).Session()

	tk.MustExec("use test")
	tk.MustExec("create table nt(id int, c1 int)")
	tk.MustExec("create table pt(id int, c1 int) partition by range (c1) (partition p10 values less than (10))")
	tk.MustExec("insert into nt values(3, 3), (4, 4), (5, 5)")
	tk.MustExec("insert into pt values(1, 1), (2, 2)")

	dbInfo, ok := domain.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NotNil(t, dbInfo)
	ntInfo, ptInfo := getClonedTableInfoFromDomain(t, "test", "nt", domain), getClonedTableInfoFromDomain(t, "test", "pt", domain)
	// change non-partition table ID to partition ID
	partID := ptInfo.Partition.Definitions[0].ID
	recreateTableWithPartitionID(t, &store, dbInfo.ID, ntInfo, ptInfo, "p10")
	ntInfo = testutil.GetTableInfoByTxn(t, store, dbInfo.ID, ntInfo.ID)
	require.Equal(t, partID, ntInfo.ID)
	// set table mode failure before refresh meta
	err := testutil.SetTableMode(sctx, t, store, de, dbInfo, ntInfo, model.TableModeImport)
	require.ErrorContains(t, err, "doesn't exist")
	testutil.RefreshMeta(sctx, t, de, dbInfo.ID, ntInfo.ID, dbInfo.Name.O, ntInfo.Name.O)
	// set table mode success after refresh meta
	err = testutil.SetTableMode(sctx, t, store, de, dbInfo, ntInfo, model.TableModeImport)
	require.NoError(t, err)
	tk.MustGetErrCode("select * from nt", errno.ErrProtectedTableMode)
	err = testutil.SetTableMode(sctx, t, store, de, dbInfo, ntInfo, model.TableModeNormal)
	require.NoError(t, err)
	tk.MustExec("select * from nt")
}

// recreateTableWithPartitionID update table ID to partition ID and recreate table.
func recreateTableWithPartitionID(t *testing.T, store *kv.Storage, dbID int64, ntInfo, ptInfo *model.TableInfo, partName string) {
	_, partDef, err := getPartitionDef(ptInfo, partName)
	require.NoError(t, err)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	err = kv.RunInNewTxn(ctx, *store, true, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		err := m.DropTableOrView(dbID, ntInfo.ID)
		require.NoError(t, err)
		ntInfo.ID = partDef.ID
		err = m.CreateTableOrView(dbID, ntInfo)
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)
}

func getPartitionDef(tblInfo *model.TableInfo, partName string) (index int, def *model.PartitionDefinition, _ error) {
	defs := tblInfo.Partition.Definitions
	for i := 0; i < len(defs); i++ {
		if strings.EqualFold(defs[i].Name.L, strings.ToLower(partName)) {
			return i, &(defs[i]), nil
		}
	}
	return index, nil, table.ErrUnknownPartition.GenWithStackByArgs(partName, tblInfo.Name.O)
}

func TestImportReplicaQueuedRename(t *testing.T) {
	for _, stmt := range []string{
		"rename table test.t to d.t", "rename table test.s to d.s, test.t to d.t",
		"rename table test.t to test.renamed", "rename table test.s to test.first, test.t to test.renamed",
	} {
		t.Run(stmt, func(t *testing.T) {
			t.Cleanup(config.RestoreFunc())
			config.UpdateGlobal(func(c *config.Config) { c.CSE.ColumnarStoreType = "columnar" })
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("create database d")
			tk.MustExec("create table test.s(a int)")
			tk.MustExec("create table test.t(a int)")
			tk.MustExec("alter table test.t set tiflash replica 1")
			tbl := getClonedTableInfoFromDomain(t, "test", "t", dom)
			db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
			require.True(t, ok)
			target := model.AlterTableModeTarget{SchemaID: db.ID, SchemaName: db.Name, TableID: tbl.ID, TableName: tbl.Name,
				TargetMode: model.TableModeImport, ImportJobID: 42}
			addRunningImport(tk, tbl, 42)
			queued, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			hold := sync.OnceFunc(func() {
				close(queued)
				<-release
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", func(chan *ddl.JobWrapper) { hold() })
			result := make(chan error, 1)
			go func() { result <- tk.ExecToErr(stmt) }()
			select {
			case <-queued:
			case <-time.After(5 * time.Second):
				t.Fatal("rename did not reach submitter")
			}
			require.NoError(t, dom.AlterTableMode(t.Context(), target))
			// Let the rename reach the owner, then enqueue the reset under the
			// original name before the rename can modify any table metadata.
			atOwner, resume := make(chan struct{}), make(chan struct{})
			continueRename := sync.OnceFunc(func() { close(resume) })
			defer continueRename()
			waitForReset := sync.OnceFunc(func() { close(atOwner); <-resume })
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionRenameTable || job.Type == model.ActionRenameTables {
					waitForReset()
				}
			})
			unblock()
			select {
			case <-atOwner:
			case <-time.After(5 * time.Second):
				t.Fatal("rename did not reach owner")
			}
			target.TargetMode = model.TableModeNormal
			reset := make(chan error, 1)
			go func() { reset <- dom.AlterTableMode(t.Context(), target) }()
			observer := testkit.NewTestKit(t, store)
			require.Eventually(t, func() bool {
				return len(observer.MustQuery("select job_id from mysql.tidb_ddl_job").Rows()) >= 2
			}, 5*time.Second, 10*time.Millisecond)
			continueRename()
			renameErr := <-result
			require.NoError(t, <-reset)
			require.Error(t, renameErr)
			require.Equal(t, tbl.ID, getClonedTableInfoFromDomain(t, "test", "t", dom).ID)
			require.NotNil(t, getClonedTableInfoFromDomain(t, "test", "s", dom))
			require.NotNil(t, getClonedTableInfoFromDomain(t, "test", "t", dom).TiFlashReplica)
		})
	}
}
