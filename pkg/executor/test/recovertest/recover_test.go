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

package recovertest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	tikvutil "github.com/tikv/client-go/v2/util"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

func TestRecoverTable(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange"))
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test_recover")
	tk.MustExec("use test_recover")
	tk.MustExec("drop table if exists t_recover")
	tk.MustExec("create table t_recover (a int);")

	timeBeforeDrop, timeAfterDrop, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	tk.MustExec("insert into t_recover values (1),(2),(3)")
	tk.MustExec("drop table t_recover")

	// if GC safe point is not exists in mysql.tidb
	tk.MustGetErrMsg("recover table t_recover", "can not get 'tikv_gc_safe_point'")
	// set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	// Should recover, and we can drop it straight away.
	tk.MustExec("recover table t_recover")
	tk.MustExec("drop table t_recover")

	require.NoError(t, gcutil.EnableGC(tk.Session()))

	// recover job is before GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeAfterDrop))
	tk.MustContainErrMsg("recover table t_recover", "Can't find dropped/truncated table 't_recover' in GC safe point")

	// set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	// if there is a new table with the same name, should return failed.
	tk.MustExec("create table t_recover (a int);")
	tk.MustGetErrMsg("recover table t_recover", infoschema.ErrTableExists.GenWithStackByArgs("t_recover").Error())

	// drop the new table with the same name, then recover table.
	tk.MustExec("rename table t_recover to t_recover2")

	// do recover table.
	tk.MustExec("recover table t_recover")

	// check recover table meta and data record.
	tk.MustQuery("select * from t_recover;").Check(testkit.Rows("1", "2", "3"))
	// check recover table autoID.
	tk.MustExec("insert into t_recover values (4),(5),(6)")
	tk.MustQuery("select * from t_recover;").Check(testkit.Rows("1", "2", "3", "4", "5", "6"))
	// check rebase auto id.
	tk.MustQuery("select a,_tidb_rowid from t_recover;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002", "6 5003"))

	// recover table by none exits job.
	err := tk.ExecToErr(fmt.Sprintf("recover table by job %d", 10000000))
	require.Error(t, err)

	// recover table by zero JobID.
	// related issue: https://github.com/pingcap/tidb/issues/46296
	err = tk.ExecToErr(fmt.Sprintf("recover table by job %d", 0))
	require.Error(t, err)

	// Disable GC by manual first, then after recover table, the GC enable status should also be disabled.
	require.NoError(t, gcutil.DisableGC(tk.Session()))

	tk.MustExec("delete from t_recover where a > 1")
	tk.MustExec("drop table t_recover")

	tk.MustExec("recover table t_recover")

	// check recover table meta and data record.
	tk.MustQuery("select * from t_recover;").Check(testkit.Rows("1"))
	// check recover table autoID.
	tk.MustExec("insert into t_recover values (7),(8),(9)")
	tk.MustQuery("select * from t_recover;").Check(testkit.Rows("1", "7", "8", "9"))

	// Recover truncate table.
	tk.MustExec("truncate table t_recover")
	tk.MustExec("rename table t_recover to t_recover_new")
	tk.MustExec("recover table t_recover")
	tk.MustExec("insert into t_recover values (10)")
	tk.MustQuery("select * from t_recover;").Check(testkit.Rows("1", "7", "8", "9", "10"))

	// Test for recover one table multiple time.
	tk.MustExec("drop table t_recover")
	tk.MustExec("flashback table t_recover to t_recover_tmp")
	err = tk.ExecToErr("recover table t_recover")
	require.True(t, infoschema.ErrTableExists.Equal(err))

	// Test drop table failed and then recover the table should also be failed.
	tk.MustExec("drop table if exists t_recover2")
	tk.MustExec("create table t_recover2 (a int);")
	jobID := int64(0)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionDropTable && jobID == 0 {
			jobID = job.ID
		}
	})
	tk.MustExec("drop table t_recover2")
	tk.MustExec("recover table by job " + strconv.Itoa(int(jobID)))
	err = tk.ExecToErr("recover table by job " + strconv.Itoa(int(jobID)))
	require.Error(t, err)
	require.Equal(t, "[schema:1050]Table 't_recover2' already been recover to 't_recover2', can't be recover repeatedly", err.Error())

	gcEnable, err := gcutil.CheckGCEnable(tk.Session())
	require.NoError(t, err)
	require.False(t, gcEnable)
}

func TestFlashbackTable(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange"))
	}()

	store := testkit.CreateMockStore(t, mockstore.WithStoreType(mockstore.EmbedUnistore))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test_flashback")
	tk.MustExec("use test_flashback")
	tk.MustExec("drop table if exists t_flashback")
	tk.MustExec("create table t_flashback (a int);")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	// Set GC enable.
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	tk.MustExec("insert into t_flashback values (1),(2),(3)")
	tk.MustExec("drop table t_flashback")

	// Test flash table with not_exist_table_name name.
	tk.MustGetErrMsg("flashback table t_not_exists", "Can't find localTemporary/dropped/truncated table: t_not_exists in DDL history jobs")

	// Test flashback table failed by there is already a new table with the same name.
	// If there is a new table with the same name, should return failed.
	tk.MustExec("create table t_flashback (a int);")
	tk.MustGetErrMsg("flashback table t_flashback", infoschema.ErrTableExists.GenWithStackByArgs("t_flashback").Error())

	// Drop the new table with the same name, then flashback table.
	tk.MustExec("rename table t_flashback to t_flashback_tmp")

	// Test for flashback table.
	tk.MustExec("flashback table t_flashback")
	// Check flashback table meta and data record.
	tk.MustQuery("select * from t_flashback;").Check(testkit.Rows("1", "2", "3"))
	// Check flashback table autoID.
	tk.MustExec("insert into t_flashback values (4),(5),(6)")
	tk.MustQuery("select * from t_flashback;").Check(testkit.Rows("1", "2", "3", "4", "5", "6"))
	// Check rebase auto id.
	tk.MustQuery("select a,_tidb_rowid from t_flashback;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002", "6 5003"))

	// Test for flashback to new table.
	tk.MustExec("drop table t_flashback")
	tk.MustExec("create table t_flashback (a int);")
	tk.MustGetErrMsg("flashback table t_flashback to ` `", dbterror.ErrWrongTableName.GenWithStack("Incorrect table name ' '").Error())
	tk.MustExec("flashback table t_flashback to t_flashback2")
	// Check flashback table meta and data record.
	tk.MustQuery("select * from t_flashback2;").Check(testkit.Rows("1", "2", "3", "4", "5", "6"))
	// Check flashback table autoID.
	tk.MustExec("insert into t_flashback2 values (7),(8),(9)")
	tk.MustQuery("select * from t_flashback2;").Check(testkit.Rows("1", "2", "3", "4", "5", "6", "7", "8", "9"))
	// Check rebase auto id.
	tk.MustQuery("select a,_tidb_rowid from t_flashback2;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002", "6 5003", "7 10001", "8 10002", "9 10003"))

	// Test for flashback one table multiple time.
	err := tk.ExecToErr("flashback table t_flashback to t_flashback4")
	require.True(t, infoschema.ErrTableExists.Equal(err))

	// Test for flashback truncated table to new table.
	tk.MustExec("truncate table t_flashback2")
	tk.MustExec("flashback table t_flashback2 to t_flashback3")
	// Check flashback table meta and data record.
	tk.MustQuery("select * from t_flashback3;").Check(testkit.Rows("1", "2", "3", "4", "5", "6", "7", "8", "9"))
	// Check flashback table autoID.
	tk.MustExec("insert into t_flashback3 values (10),(11)")
	tk.MustQuery("select * from t_flashback3;").Check(testkit.Rows("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"))
	// Check rebase auto id.
	tk.MustQuery("select a,_tidb_rowid from t_flashback3;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002", "6 5003", "7 10001", "8 10002", "9 10003", "10 15001", "11 15002"))

	// Test for flashback drop partition table.
	tk.MustExec("drop table if exists t_p_flashback")
	tk.MustExec("create table t_p_flashback (a int) partition by hash(a) partitions 4;")
	tk.MustExec("insert into t_p_flashback values (1),(2),(3)")
	tk.MustExec("drop table t_p_flashback")
	tk.MustExec("flashback table t_p_flashback")
	// Check flashback table meta and data record.
	tk.MustQuery("select * from t_p_flashback order by a;").Check(testkit.Rows("1", "2", "3"))
	// Check flashback table autoID.
	tk.MustExec("insert into t_p_flashback values (4),(5)")
	tk.MustQuery("select a,_tidb_rowid from t_p_flashback order by a;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002"))

	// Test for flashback truncate partition table.
	tk.MustExec("truncate table t_p_flashback")
	tk.MustExec("flashback table t_p_flashback to t_p_flashback1")
	// Check flashback table meta and data record.
	tk.MustQuery("select * from t_p_flashback1 order by a;").Check(testkit.Rows("1", "2", "3", "4", "5"))
	// Check flashback table autoID.
	tk.MustExec("insert into t_p_flashback1 values (6)")
	tk.MustQuery("select a,_tidb_rowid from t_p_flashback1 order by a;").Check(testkit.Rows("1 1", "2 2", "3 3", "4 5001", "5 5002", "6 10001"))

	tk.MustExec("drop database if exists Test2")
	tk.MustExec("create database Test2")
	tk.MustExec("use Test2")
	tk.MustExec("create table t (a int);")
	tk.MustExec("insert into t values (1),(2)")
	tk.MustExec("drop table t")
	tk.MustExec("flashback table t")
	tk.MustQuery("select a from t order by a").Check(testkit.Rows("1", "2"))

	tk.MustExec("drop table t")
	tk.MustExec("drop database if exists Test3")
	tk.MustExec("create database Test3")
	tk.MustExec("use Test3")
	tk.MustExec("create table t (a int);")
	tk.MustExec("drop table t")
	tk.MustExec("drop database Test3")
	tk.MustExec("use Test2")
	tk.MustExec("flashback table t")
	tk.MustExec("insert into t values (3)")
	tk.MustQuery("select a from t order by a").Check(testkit.Rows("1", "2", "3"))

	// A standalone flashback cannot prove that historical child rows still
	// match the current parent table. In particular, a newly created table that
	// reuses the historical parent name is a different object.
	tk.MustExec("drop database if exists fk_flashback")
	tk.MustExec("create database fk_flashback")
	tk.MustExec("use fk_flashback")
	tk.MustExec("create table p (id int primary key)")
	tk.MustExec("create table c (id int primary key, pid int, foreign key (pid) references p(id))")
	tk.MustExec("insert into p values (1)")
	tk.MustExec("insert into c values (2, 1)")
	tk.MustExec("drop table c")
	tk.MustExec("drop table p")
	// The old external endpoint must not become an apparent self-reference
	// when the child is restored under its former parent's name.
	tk.MustGetErrCode("flashback table c to p", errno.ErrUnsupportedDDLOperation)
	tk.MustQuery("show tables like 'p'").Check(testkit.Rows())
	tk.MustExec("create table p (id int primary key)")
	tk.MustGetErrCode("flashback table c", errno.ErrUnsupportedDDLOperation)
	tk.MustQuery("show tables like 'c'").Check(testkit.Rows())

	// The same guard applies when recovering a parent that is currently
	// referenced by another table.
	tk.MustExec("drop table p")
	tk.MustExec("set foreign_key_checks = 0")
	tk.MustExec("create table c (id int primary key, pid int, foreign key (pid) references p(id))")
	tk.MustGetErrCode("recover table p", errno.ErrUnsupportedDDLOperation)

	// Renaming a self-referencing table during flashback must also rename the
	// recovered foreign-key endpoint.
	tk.MustExec("drop database if exists fk_self_flashback")
	tk.MustExec("create database fk_self_flashback")
	tk.MustExec("use fk_self_flashback")
	tk.MustExec("set foreign_key_checks = 1")
	tk.MustExec("create table tree (id int primary key, parent_id int, foreign key (parent_id) references tree(id) on delete cascade)")
	tk.MustExec("insert into tree values (1, null), (2, 1)")
	tk.MustExec("drop table tree")
	tk.MustExec("flashback table tree to restored_tree")
	tk.MustQuery("select referenced_table_name from information_schema.key_column_usage where table_schema = 'fk_self_flashback' and table_name = 'restored_tree' and referenced_table_name is not null").Check(testkit.Rows("restored_tree"))
	tk.MustExec("insert into restored_tree values (3, 1)")
	tk.MustExec("delete from restored_tree where id = 1")
	tk.MustQuery("select * from restored_tree").Check(testkit.Rows())
}

type recoverTableSnapshotReadError struct {
	meta.Reader
	err error
}

func (r recoverTableSnapshotReadError) GetTable(int64, int64) (*model.TableInfo, error) {
	return nil, r.err
}

func TestFlashbackTableForeignKeyOwnerCheck(t *testing.T) {
	for _, tt := range []struct {
		name          string
		replaceParent bool
	}{
		{name: "unchanged_parent"},
		{name: "new_child_of_replacement_parent", replaceParent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithStoreType(mockstore.EmbedUnistore))
			tk := testkit.NewTestKit(t, store)
			flashTK := testkit.NewTestKit(t, store)
			tk.MustExec("create database fk_owner_flashback")
			tk.MustExec("use fk_owner_flashback")
			flashTK.MustExec("use fk_owner_flashback")
			tk.MustExec("set foreign_key_checks = 1")
			t.Cleanup(func() { tk.MustExec("set foreign_key_checks = 1") })
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			t.Cleanup(resetGC)
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			require.NoError(t, gcutil.EnableGC(tk.Session()))
			tk.MustExec("create table p (id int primary key)")
			tk.MustExec("insert into p values (1)")
			oldParent, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("fk_owner_flashback"), ast.NewCIStr("p"))
			require.NoError(t, err)
			oldID := oldParent.Meta().ID
			tk.MustExec("drop table p")

			ownerJobIDs := make(chan int64, 1)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionRecoverTable && job.TableID == oldID {
					select {
					case ownerJobIDs <- job.ID:
					default:
					}
				}
			})
			beforeQueue := make(chan bool, 1)
			release := make(chan struct{})
			var releaseOnce sync.Once
			resume := func() { releaseOnce.Do(func() { close(release) }) }
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			t.Cleanup(cancel)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckRecoverTableForeignKeys", func(info *model.RecoverTableInfo) {
				if info.TableInfo.ID != oldID {
					return
				}
				// Pause the client after the real frontend check, before a recover
				// job can block the concurrent FK DDLs on p's table dependency.
				select {
				case beforeQueue <- flashTK.Session().GetSessionVars().StmtCtx.IsDDLJobInQueue.Load():
				case <-ctx.Done():
					return
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			result := make(chan error, 1)
			finished := make(chan struct{})
			t.Cleanup(func() {
				resume()
				cancel()
				select {
				case <-finished:
				case <-time.After(10 * time.Second):
					t.Error("FLASHBACK did not finish after releasing the frontend barrier")
				}
			})
			go func() {
				defer close(finished)
				rs, execErr := flashTK.ExecWithContext(ctx, "flashback table p")
				if rs != nil {
					closeErr := rs.Close()
					if execErr == nil {
						execErr = closeErr
					}
				}
				result <- execErr
			}()
			select {
			case queued := <-beforeQueue:
				require.False(t, queued, "the frontend barrier must precede job submission")
			case execErr := <-result:
				t.Fatalf("FLASHBACK returned before the frontend barrier: %v", execErr)
			case <-ctx.Done():
				t.Fatal("FLASHBACK did not reach the frontend barrier")
			}

			if tt.replaceParent {
				// No recovery job is queued yet, so these FK DDLs cannot wait on
				// its exclusive dependency on p. The child belongs to a new p,
				// whose rows do not match the historical parent being recovered.
				tk.MustExecWithContext(ctx, "create table p (id int primary key)")
				replacement, lookupErr := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("fk_owner_flashback"), ast.NewCIStr("p"))
				require.NoError(t, lookupErr)
				require.NotEqual(t, oldID, replacement.Meta().ID)
				tk.MustExecWithContext(ctx, "insert into p values (2)")
				tk.MustExecWithContext(ctx, "create table c (id int primary key, pid int, foreign key (pid) references p(id))")
				tk.MustExecWithContext(ctx, "insert into c values (1, 2)")
				tk.MustExecWithContext(ctx, "set foreign_key_checks = 0")
				tk.MustExecWithContext(ctx, "drop table p")
				tk.MustExecWithContext(ctx, "set foreign_key_checks = 1")
				require.Len(t, dom.InfoSchema().GetTableReferredForeignKeys("fk_owner_flashback", "p"), 1)
			}
			resume()
			select {
			case err = <-result:
			case <-ctx.Done():
				t.Fatal("FLASHBACK did not finish after the frontend barrier")
			}
			var ownerJobID int64
			select {
			case ownerJobID = <-ownerJobIDs:
			default:
				t.Fatal("FLASHBACK did not reach the owner-side recovery check")
			}
			require.Positive(t, ownerJobID)
			history, historyErr := ddl.GetHistoryJobByID(tk.Session(), ownerJobID)
			require.NoError(t, historyErr)
			require.NotNil(t, history)
			require.Equal(t, oldID, history.TableID)
			if tt.replaceParent {
				require.True(t, dbterror.ErrGeneralUnsupportedDDL.Equal(err), "unexpected recovery result: %v", err)
				require.True(t, history.IsCancelled())
				require.True(t, dbterror.ErrGeneralUnsupportedDDL.Equal(history.Error))
				tk.MustQuery("show tables like 'p'").Check(testkit.Rows())
				_, exists := dom.InfoSchema().TableByID(context.Background(), oldID)
				require.False(t, exists)
				tk.MustQuery("select * from c").Check(testkit.Rows("1 2"))
				require.Len(t, dom.InfoSchema().GetTableReferredForeignKeys("fk_owner_flashback", "p"), 1)
			} else {
				require.NoError(t, err)
				require.True(t, history.IsSynced())
				tk.MustQuery("select * from p").Check(testkit.Rows("1"))
			}
		})
	}

	for _, version := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		for _, tc := range []struct {
			name      string
			external  bool
			rename    bool
			transient bool
		}{
			{name: "external_rename", external: true, rename: true},
			{name: "self_rename", rename: true},
			{name: "self_same_name"},
			{name: "self_rename_transient", rename: true, transient: true},
		} {
			t.Run(fmt.Sprintf("legacy_%s/%s", version, tc.name), func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithStoreType(mockstore.EmbedUnistore))
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("create database fk_owner_legacy_flashback")
				tk.MustExec("use fk_owner_legacy_flashback")
				timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
				t.Cleanup(resetGC)
				tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
				require.NoError(t, gcutil.EnableGC(tk.Session()))
				if tc.external {
					tk.MustExec("create table p (id int primary key)")
					tk.MustExec("create table c (id int primary key, pid int, foreign key (pid) references p(id))")
					tk.MustExec("insert into p values (1)")
					tk.MustExec("insert into c values (2, 1)")
				} else {
					tk.MustExec("create table c (id int primary key, pid int, foreign key (pid) references c(id) on delete cascade)")
					tk.MustExec("insert into c values (1, null), (2, 1)")
				}
				schema, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("fk_owner_legacy_flashback"))
				require.True(t, ok)
				child, err := dom.InfoSchema().TableByName(context.Background(), schema.Name, ast.NewCIStr("c"))
				require.NoError(t, err)
				restoredTable := child.Meta().Clone()
				dropJobIDs := make(chan int64, 1)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
					if job.Type == model.ActionDropTable && job.TableID == restoredTable.ID {
						select {
						case dropJobIDs <- job.ID:
						default:
						}
					}
				})
				tk.MustExec("drop table c")
				var dropJobID int64
				select {
				case dropJobID = <-dropJobIDs:
				default:
					t.Fatal("DROP TABLE did not reach the owner")
				}
				dropJob, err := ddl.GetHistoryJobByID(tk.Session(), dropJobID)
				require.NoError(t, err)
				require.NotNil(t, dropJob)
				if tc.external {
					tk.MustExec("drop table p")
				}
				snapshotTS := ddl.GetRecoverSnapshotTS(dropJob)
				autoIDs, err := dom.GetSnapshotMeta(snapshotTS).GetAutoIDAccessors(schema.ID, restoredTable.ID).Get()
				require.NoError(t, err)

				var snapshotMu sync.Mutex
				snapshotCalls := 0
				if tc.transient {
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/recoverTableForeignKeySnapshot", func(info *model.RecoverTableInfo, reader *meta.Reader) {
						if info.TableInfo.ID != restoredTable.ID {
							return
						}
						snapshotMu.Lock()
						defer snapshotMu.Unlock()
						snapshotCalls++
						if snapshotCalls == 1 {
							*reader = recoverTableSnapshotReadError{Reader: *reader, err: kv.ErrTxnRetryable}
						}
					})
				}

				// Submit each persisted argument version directly, as an older
				// frontend would, without invoking the current frontend guard.
				if tc.rename {
					restoredTable.Name = ast.NewCIStr("p")
					if !tc.external {
						restoredTable.ForeignKeys[0].RefTable = restoredTable.Name
					}
				}
				restoredTable.State = model.StateNone
				recoverInfo := &model.RecoverTableInfo{
					SchemaID:      schema.ID,
					TableInfo:     restoredTable,
					DropJobID:     dropJobID,
					SnapshotTS:    snapshotTS,
					AutoIDs:       autoIDs,
					OldSchemaName: schema.Name.L,
					OldTableName:  "c",
				}
				job := &model.Job{
					Version:    version,
					SchemaID:   schema.ID,
					SchemaName: schema.Name.L,
					TableID:    restoredTable.ID,
					TableName:  restoredTable.Name.L,
					Type:       model.ActionRecoverTable,
					BinlogInfo: &model.HistoryInfo{},
				}
				if tc.rename {
					job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{
						{Database: schema.Name.L, Table: "c"},
						{Database: schema.Name.L, Table: "p"},
					}
				}
				args := &model.RecoverArgs{
					RecoverInfo: &model.RecoverSchemaInfo{RecoverTableInfos: []*model.RecoverTableInfo{recoverInfo}},
				}
				err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), ddl.NewJobWrapperWithArgs(job, args, true))
				require.Positive(t, job.ID)
				history, historyErr := ddl.GetHistoryJobByID(tk.Session(), job.ID)
				require.NoError(t, historyErr)
				require.NotNil(t, history)
				require.Equal(t, version, history.Version)
				historyArgs, historyErr := model.GetRecoverArgs(history)
				require.NoError(t, historyErr)
				historyInfo := historyArgs.RecoverTableInfos()[0]
				require.Equal(t, "c", historyInfo.OldTableName)
				require.Equal(t, schema.Name.L, historyInfo.OldSchemaName)
				require.Equal(t, snapshotTS, historyInfo.SnapshotTS)
				if tc.external {
					require.True(t, dbterror.ErrGeneralUnsupportedDDL.Equal(err), "unexpected recovery result: %v", err)
					require.True(t, history.IsCancelled())
					require.True(t, dbterror.ErrGeneralUnsupportedDDL.Equal(history.Error))
					tk.MustQuery("show tables").Check(testkit.Rows())
					_, exists := dom.InfoSchema().TableByID(context.Background(), restoredTable.ID)
					require.False(t, exists)
				} else {
					require.NoError(t, err)
					require.True(t, history.IsSynced())
					target := restoredTable.Name.L
					tk.MustQuery("select referenced_table_name from information_schema.key_column_usage where table_schema = 'fk_owner_legacy_flashback' and table_name = '" + target + "' and referenced_table_name is not null").Check(testkit.Rows(target))
					tk.MustQuery("select count(*) from " + target).Check(testkit.Rows("2"))
					tk.MustExec("insert into " + target + " values (3, 1)")
					tk.MustExec("delete from " + target + " where id = 1")
					tk.MustQuery("select * from " + target).Check(testkit.Rows())
					if tc.transient {
						snapshotMu.Lock()
						require.GreaterOrEqual(t, snapshotCalls, 2)
						snapshotMu.Unlock()
						require.Positive(t, history.ErrorCount)
					}
				}
			})
		}
	}
}

func TestRecoverTempTable(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test_recover")
	tk.MustExec("use test_recover")
	tk.MustExec("drop table if exists t_recover")
	tk.MustExec("create global temporary table t_recover (a int) on commit delete rows;")

	tk.MustExec("use test_recover")
	tk.MustExec("drop table if exists tmp2_recover")
	tk.MustExec("create temporary table tmp2_recover (a int);")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()
	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	tk.MustExec("drop table t_recover")
	tk.MustGetErrCode("recover table t_recover;", errno.ErrUnsupportedDDLOperation)
	tk.MustGetErrCode("flashback table t_recover;", errno.ErrUnsupportedDDLOperation)
	tk.MustExec("drop table tmp2_recover")
	tk.MustGetErrMsg("recover table tmp2_recover;", "Can't find localTemporary/dropped/truncated table: tmp2_recover in DDL history jobs")
	tk.MustGetErrMsg("flashback table tmp2_recover;", "Can't find localTemporary/dropped/truncated table: tmp2_recover in DDL history jobs")
}

func TestRecoverTableMeetError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@GLOBAL.tidb_ddl_error_count_limit=3")
	tk.MustExec("create database if not exists test_recover")
	tk.MustExec("use test_recover")
	tk.MustExec("drop table if exists t_recover")
	tk.MustExec("create table t_recover (a int);")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	tk.MustExec("insert into t_recover values (1),(2),(3)")
	tk.MustExec("drop table t_recover")

	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	// Should recover, and we can drop it straight away.
	tk.MustExec("recover table t_recover")
	tk.MustQuery("select * from t_recover").Check(testkit.Rows("1", "2", "3"))
	tk.MustExec("drop table t_recover")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", `return(1)`))
	tk.MustContainErrMsg("recover table t_recover", "mock update version and tableInfo error")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr"))
	tk.MustContainErrMsg("select * from t_recover", "Table 'test_recover.t_recover' doesn't exist")
}

func TestRecoverTablePrivilege(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_recover")
	tk.MustExec("create table t_recover (a int);")
	tk.MustExec("drop table t_recover")

	// Recover without drop/create privilege.
	tk.MustExec("CREATE USER 'testrecovertable'@'localhost';")
	newTk := testkit.NewTestKit(t, store)
	require.NoError(t, newTk.Session().Auth(&auth.UserIdentity{Username: "testrecovertable", Hostname: "localhost"}, nil, nil, nil))
	newTk.MustGetErrCode("recover table t_recover", errno.ErrTableaccessDenied)
	newTk.MustGetErrCode("flashback table t_recover", errno.ErrTableaccessDenied)

	// Got drop privilege, still failed.
	tk.MustExec("grant drop on *.* to 'testrecovertable'@'localhost';")
	newTk.MustGetErrCode("recover table t_recover", errno.ErrTableaccessDenied)
	newTk.MustGetErrCode("flashback table t_recover", errno.ErrTableaccessDenied)

	// Got select, create and drop privilege, execute success.
	tk.MustExec("grant select,create on *.* to 'testrecovertable'@'localhost';")
	newTk.MustExec("use test")
	newTk.MustExec("recover table t_recover")
	newTk.MustExec("drop table t_recover")
	newTk.MustExec("flashback table t_recover")

	tk.MustExec("drop user 'testrecovertable'@'localhost';")
}

const nextGenFlashbackSkip = "FLASHBACK CLUSTER is not supported in nextgen"

func TestRecoverClusterMeetError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// Flashback without super privilege.
	tk.MustExec("CREATE USER 'testflashback'@'localhost';")
	newTk := testkit.NewTestKit(t, store)
	user := &auth.UserIdentity{Username: "testflashback", Hostname: "localhost"}
	require.NoError(t, newTk.Session().Auth(user, nil, nil, nil))
	const flashbackToTimestamp = "flashback cluster to timestamp '%s'"
	restoreTime := time.Now().Add(-30 * time.Second)
	sql := fmt.Sprintf(flashbackToTimestamp, restoreTime)
	newTk.MustGetErrCode(sql, errno.ErrPrivilegeCheckFail)
	tk.MustExec("drop user 'testflashback'@'localhost';")

	if kerneltype.IsNextGen() {
		expected := variable.ErrNotSupportedInNextGen
		tk.MustGetDBError(
			"flashback cluster to timestamp '2020-01-01 00:00:00'", expected,
		)
		tk.MustGetDBError("flashback cluster to tso 1", expected)
		tk.MustQuery(
			"select job_id from mysql.tidb_ddl_job where type = ?",
			int(model.ActionFlashbackCluster),
		).Check(testkit.Rows())
		tk.MustQuery(
			"admin show ddl jobs 100 where job_type = 'flashback cluster'",
		).Check(testkit.Rows())
		return
	}

	tk.MustContainErrMsg(fmt.Sprintf("flashback cluster to timestamp '%s'", time.Now().Add(30*time.Second)), "Not support flashback cluster in non-TiKV env")

	ts, _ := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	flashbackTs := oracle.GetTimeFromTS(ts)

	injectSafeTS := oracle.GoTimeToTS(flashbackTs.Add(10 * time.Second))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS)))

	// Get GC safe point error.
	tk.MustContainErrMsg(fmt.Sprintf("flashback cluster to timestamp '%s'", time.Now().Add(30*time.Second)), "cannot set flashback timestamp to future time")
	tk.MustContainErrMsg(fmt.Sprintf("flashback cluster to timestamp '%s'", time.Now().Add(0-30*time.Second)), "can not get 'tikv_gc_safe_point'")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point.
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	// out of GC safe point range.
	tk.MustGetErrCode(fmt.Sprintf("flashback cluster to timestamp '%s'", time.Now().Add(0-60*60*60*time.Second)), int(variable.ErrSnapshotTooOld.Code()))

	if kerneltype.IsClassic() {
		// detect modify system table
		nowTS, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		tk.MustExec("truncate table mysql.stats_meta")
		errorMsg := fmt.Sprintf("[ddl:-1]Detected modified system table during [%s, now), can't do flashback", oracle.GetTimeFromTS(nowTS).Format(types.TimeFSPFormat))
		tk.MustGetErrMsg(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(nowTS).Format(types.TimeFSPFormat)), errorMsg)
	}
	// update tidb_server_version
	nowTS, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)
	tk.MustExec("update mysql.tidb set VARIABLE_VALUE=VARIABLE_VALUE+1 where VARIABLE_NAME='tidb_server_version'")
	errorMsg := fmt.Sprintf("[ddl:-1]Detected TiDB upgrade during [%s, now), can't do flashback", oracle.GetTimeFromTS(nowTS).Format(types.TimeFSPFormat))
	tk.MustGetErrMsg(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(nowTS).Format(types.TimeFSPFormat)), errorMsg)

	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
}

func TestFlashbackWithSafeTs(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/changeFlashbackGetMinSafeTimeTimeout", `return(0)`))

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point.
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	time.Sleep(time.Second)
	ts, _ := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	flashbackTs := oracle.GetTimeFromTS(ts)
	testcases := []struct {
		name         string
		sql          string
		injectSafeTS uint64
		// compareWithSafeTS will be 0 if FlashbackTS==SafeTS, -1 if FlashbackTS < SafeTS, and +1 if FlashbackTS > SafeTS.
		compareWithSafeTS int
	}{
		{
			name:              "5 seconds ago to now, safeTS 5 secs ago",
			sql:               fmt.Sprintf("flashback cluster to timestamp '%s'", flashbackTs),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs),
			compareWithSafeTS: 0,
		},
		{
			name:              "10 seconds ago to now, safeTS 5 secs ago",
			sql:               fmt.Sprintf("flashback cluster to timestamp '%s'", flashbackTs),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs.Add(10 * time.Second)),
			compareWithSafeTS: -1,
		},
		{
			name:              "5 seconds ago to now, safeTS 10 secs ago",
			sql:               fmt.Sprintf("flashback cluster to timestamp '%s'", flashbackTs),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs.Add(-10 * time.Second)),
			compareWithSafeTS: 1,
		},
	}
	for _, testcase := range testcases {
		t.Log(testcase.name)
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", testcase.injectSafeTS)))
		if testcase.compareWithSafeTS == 1 {
			start := time.Now()
			tk.MustContainErrMsg(testcase.sql,
				"cannot set flashback timestamp after min-resolved-ts")
			// When set `flashbackGetMinSafeTimeTimeout` = 0, no retry for `getStoreGlobalMinSafeTS`.
			require.Less(t, time.Since(start), time.Second)
		} else {
			tk.MustExec(testcase.sql)
		}
	}
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/changeFlashbackGetMinSafeTimeTimeout"))
}

func TestFlashbackTSOWithSafeTs(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/changeFlashbackGetMinSafeTimeTimeout", `return(0)`))

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point.
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	time.Sleep(time.Second)
	ts, _ := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	flashbackTs := oracle.GetTimeFromTS(ts)
	testcases := []struct {
		name         string
		sql          string
		injectSafeTS uint64
		// compareWithSafeTS will be 0 if FlashbackTS==SafeTS, -1 if FlashbackTS < SafeTS, and +1 if FlashbackTS > SafeTS.
		compareWithSafeTS int
	}{
		{
			name:              "5 seconds ago to now, safeTS 5 secs ago",
			sql:               fmt.Sprintf("flashback cluster to tso %d", ts),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs),
			compareWithSafeTS: 0,
		},
		{
			name:              "10 seconds ago to now, safeTS 5 secs ago",
			sql:               fmt.Sprintf("flashback cluster to tso %d", ts),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs.Add(10 * time.Second)),
			compareWithSafeTS: -1,
		},
		{
			name:              "5 seconds ago to now, safeTS 10 secs ago",
			sql:               fmt.Sprintf("flashback cluster to tso %d", ts),
			injectSafeTS:      oracle.GoTimeToTS(flashbackTs.Add(-10 * time.Second)),
			compareWithSafeTS: 1,
		},
	}
	for _, testcase := range testcases {
		t.Log(testcase.name)
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", testcase.injectSafeTS)))
		if testcase.compareWithSafeTS == 1 {
			start := time.Now()
			tk.MustContainErrMsg(testcase.sql,
				"cannot set flashback timestamp after min-resolved-ts")
			// When set `flashbackGetMinSafeTimeTimeout` = 0, no retry for `getStoreGlobalMinSafeTS`.
			require.Less(t, time.Since(start), time.Second)
		} else {
			tk.MustExec(testcase.sql)
		}
	}
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/changeFlashbackGetMinSafeTimeTimeout"))
}

func TestFlashbackRetryGetMinSafeTime(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point.
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	time.Sleep(time.Second)
	ts, _ := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	flashbackTs := oracle.GetTimeFromTS(ts)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", oracle.GoTimeToTS(flashbackTs.Add(-10*time.Minute)))))

	go func() {
		time.Sleep(2 * time.Second)
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(flashbackTs.Add(10*time.Minute)))))
	}()

	start := time.Now()
	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", flashbackTs))
	duration := time.Since(start)
	require.Greater(t, duration, 2*time.Second)
	require.Less(t, duration, 5*time.Second)

	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
}

func TestFlashbackReadOnlySchemaCompatibility(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	beforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, beforeDrop))
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	tk.MustExec("create database flashback_source")
	source, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("flashback_source"))
	require.True(t, ok)
	snapshot, err := store.CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	tk.MustExec("drop database flashback_source")
	pdStore, ok := store.(kv.StorageWithPD)
	require.True(t, ok)
	gcStates := pdStore.GetPDClient().GetGCStatesClient(uint32(store.GetCodec().GetKeyspaceID()))
	readOnlyRecovery := func() *model.RecoverSchemaInfo {
		db := source.Clone()
		db.ReadOnly = true
		return &model.RecoverSchemaInfo{DBInfo: db, OldSchemaName: source.Name, SnapshotTS: snapshot.Ver}
	}

	const serverInfo = "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo"
	const mixed = "return(`{\"current\":{\"schema_read_only\":true},\"old\":{}}`)"
	for _, stage := range []string{"submission", "publication"} {
		t.Run(stage, func(t *testing.T) {
			if stage == "submission" {
				testfailpoint.Enable(t, serverInfo, mixed)
			}
			var reachedOwner atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type != model.ActionRecoverSchema {
					return
				}
				reachedOwner.Store(true)
				if stage == "publication" && job.SchemaState == model.StateWriteOnly {
					testfailpoint.Enable(t, serverInfo, mixed)
				}
			})
			err := dom.DDLExecutor().RecoverSchema(tk.Session(), readOnlyRecovery())
			require.ErrorContains(t, err, "do not support database read-only mode")
			require.Equal(t, stage == "publication", reachedOwner.Load())
			require.False(t, dom.InfoSchema().SchemaExists(source.Name))
			enabled, err := gcutil.CheckGCEnable(tk.Session())
			require.NoError(t, err)
			require.True(t, enabled)
			state, err := gcStates.GetGCState(t.Context(), pdgc.ExcludeGCBarriers(false))
			require.NoError(t, err)
			barriers, err := state.GetGCBarriers()
			require.NoError(t, err)
			require.Empty(t, barriers)
		})
	}

	t.Run("writable schema with mixed nodes", func(t *testing.T) {
		testfailpoint.Enable(t, serverInfo, mixed)
		tk.MustExec("flashback database flashback_source")
		db, ok := dom.InfoSchema().SchemaByName(source.Name)
		require.True(t, ok)
		require.False(t, db.ReadOnly)
		tk.MustExec("drop database flashback_source")
	})
	require.NoError(t, dom.DDLExecutor().RecoverSchema(tk.Session(), readOnlyRecovery()))
	db, ok := dom.InfoSchema().SchemaByName(source.Name)
	require.True(t, ok)
	require.True(t, db.ReadOnly)
}

func TestFlashbackSchema(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", `return(true)`)

	store := testkit.CreateMockStore(t, mockstore.WithStoreType(mockstore.EmbedUnistore))

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 2")
	tk.MustExec("create database if not exists test_flashback")
	tk.MustExec("use test_flashback")
	tk.MustExec("drop table if exists t_flashback")
	tk.MustExec("create table t_flashback (a int)")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// if GC safe point is not exists in mysql.tidb
	tk.MustGetErrMsg("flashback database db_not_exists", "can not get 'tikv_gc_safe_point'")
	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	// Set GC enable.
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	tk.MustExec("insert into t_flashback values (1),(2),(3)")
	tk.MustExec("drop database test_flashback")

	// even PD is down, the job can not be canceled for now.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockClearTablePlacementAndBundlesErr", `4*return()`)
	tk.MustExec("flashback database test_flashback")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/mockClearTablePlacementAndBundlesErr")

	// Test flashback database with db_not_exists name.
	tk.MustGetErrMsg("flashback database db_not_exists", "Can't find dropped database: db_not_exists in DDL history jobs")
	tk.MustGetErrMsg("flashback database test_flashback to test_flashback2", infoschema.ErrDatabaseExists.GenWithStack("Schema 'test_flashback' already been recover to 'test_flashback', can't be recover repeatedly").Error())

	// Test flashback database failed by there is already a new database with the same name.
	// If there is a new database with the same name, should return failed.
	tk.MustExec("create database db_flashback")
	tk.MustGetErrMsg("flashback schema db_flashback", infoschema.ErrDatabaseExists.GenWithStackByArgs("db_flashback").Error())

	//  Test for flashback schema.
	tk.MustExec("drop database if exists test1")
	tk.MustExec("create database test1")
	tk.MustExec("use test1")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create table t1 (a int)")
	tk.MustExec("insert into t values (1),(2),(3)")
	tk.MustExec("insert into t1 values (4),(5),(6)")
	tk.MustExec("drop database test1")
	tk.MustExec("flashback schema test1")
	tk.MustExec("use test1")
	tk.MustQuery("select a from t order by a").Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery("select a from t1 order by a").Check(testkit.Rows("4", "5", "6"))
	tk.MustExec("drop database test1")
	tk.MustExec("flashback schema test1 to test2")
	tk.MustExec("use test2")
	tk.MustQuery("select a from t order by a").Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery("select a from t1 order by a").Check(testkit.Rows("4", "5", "6"))

	tk.MustExec("drop database if exists t_recover")
	tk.MustExec("create database t_recover")
	tk.MustExec("drop database t_recover")

	// Recover without drop/create privilege.
	tk.MustExec("CREATE USER 'testflashbackschema'@'localhost';")
	newTk := testkit.NewTestKit(t, store)
	require.NoError(t, newTk.Session().Auth(&auth.UserIdentity{Username: "testflashbackschema", Hostname: "localhost"}, nil, nil, nil))
	newTk.MustGetErrCode("flashback database t_recover", errno.ErrDBaccessDenied)

	// Got drop privilege, still failed.
	tk.MustExec("grant drop on *.* to 'testflashbackschema'@'localhost';")
	newTk.MustGetErrCode("flashback database t_recover", errno.ErrDBaccessDenied)

	// Got create and drop privilege, execute success.
	tk.MustExec("grant create on *.* to 'testflashbackschema'@'localhost';")
	newTk.MustExec("flashback schema t_recover")

	tk.MustExec("drop user 'testflashbackschema'@'localhost';")
}

func TestFlashbackSchemaWithManyTables(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", `return(true)`)

	store := testkit.CreateMockStore(t, mockstore.WithStoreType(mockstore.EmbedUnistore))

	// Constrain the flashback workload without constraining system-table bootstrap.
	backup := kv.TxnEntrySizeLimit.Load()
	kv.TxnEntrySizeLimit.Store(50010)
	t.Cleanup(func() {
		kv.TxnEntrySizeLimit.Store(backup)
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 2")
	tk.MustExec("set @@global.tidb_enable_fast_create_table=ON")
	tk.MustExec("drop database if exists many_tables")
	tk.MustExec("create database if not exists many_tables")
	tk.MustExec("use many_tables")

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	// Set GC enable.
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	var wg util.WaitGroupWrapper
	for i := range 10 {
		idx := i
		wg.Run(func() {
			tkit := testkit.NewTestKit(t, store)
			tkit.MustExec("use many_tables")
			for j := range 70 {
				tkit.MustExec(fmt.Sprintf("create table t_%d_%d (a int)", idx, j))
			}
		})
	}
	wg.Wait()

	tk.MustExec("drop database many_tables")

	tk.MustExec("flashback database many_tables")

	tk.MustQuery("select count(*) from many_tables.t_0_0").Check(testkit.Rows("0"))
}

func TestFlashbackSchemaViews(t *testing.T) {
	for _, rename := range []bool{false, true} {
		t.Run(fmt.Sprintf("rename=%t", rename), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			tk.MustExec("create database view_recover")
			tk.MustExec("create table view_recover.t (a int not null)")
			tk.MustExec("insert into view_recover.t values (1), (2)")
			tk.MustExec("create database view_recover_external")
			tk.MustExec("create table view_recover_external.t (a int not null)")
			tk.MustExec("insert into view_recover_external.t values (10)")
			tk.MustExec("set sql_mode = 'ANSI_QUOTES'")
			tk.MustExec(`create algorithm=merge sql security invoker view view_recover.v (a, literal, encoded) as
				select "view_recover"."t"."a", 'view_recover.t', _latin1'view_recover.t' from "view_recover"."t"`)
			tk.MustExec("set sql_mode = default")
			tk.MustExec("create view view_recover.v_nested as select a from view_recover.v where exists (select 1 from view_recover.t where t.a = v.a)")
			tk.MustExec("create view view_recover.v_external as select t.a, e.a as external_a from view_recover.t as t cross join view_recover_external.t as e")
			tk.MustExec("create view view_recover.v_star as select view_recover.t.* from view_recover.t")
			tk.MustExec("create view view_recover.v_cte as with view_recover as (select a from view_recover.t) select view_recover.a from view_recover union all select a from view_recover_external.t")
			view, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("view_recover"), ast.NewCIStr("v"))
			require.NoError(t, err)
			originalViewInfo := *view.Meta().View
			checkViews := func(dbName string, extraRow bool) {
				rows := []string{"1 view_recover.t view_recover.t latin1", "2 view_recover.t view_recover.t latin1"}
				values := []string{"1", "2"}
				externalRows := []string{"1 10", "2 10"}
				if extraRow {
					rows = append(rows, "3 view_recover.t view_recover.t latin1")
					values = append(values, "3")
					externalRows = append(externalRows, "3 10")
				}
				tk.MustQuery("select a, literal, encoded, charset(encoded) from " + dbName + ".v order by a").Check(testkit.Rows(rows...))
				for _, name := range []string{"v_nested", "v_star"} {
					tk.MustQuery("select * from " + dbName + "." + name + " order by a").Check(testkit.Rows(values...))
				}
				tk.MustQuery("select * from " + dbName + ".v_external order by a").Check(testkit.Rows(externalRows...))
				tk.MustQuery("select * from " + dbName + ".v_cte order by a").Check(testkit.Rows(append(values, "10")...))
			}
			checkViews("view_recover", false)
			tk.MustExec("drop database view_recover")
			dbName, recoverSQL := "view_recover", "flashback database view_recover"
			if rename {
				dbName = "view_recovered"
				recoverSQL += " to " + dbName
			}
			tk.MustExec(recoverSQL)
			checkViews(dbName, false)
			view, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("v"))
			require.NoError(t, err)
			recoveredViewInfo := *view.Meta().View
			recoveredViewInfo.SelectStmt = originalViewInfo.SelectStmt
			require.Equal(t, originalViewInfo, recoveredViewInfo)
			if rename {
				// Reusing the old name must not silently redirect recovered views.
				tk.MustExec("create database view_recover")
				tk.MustExec("create table view_recover.t (a int not null)")
				tk.MustExec("insert into view_recover.t values (99)")
				checkViews(dbName, false)
			}
			tk.MustExec("insert into " + dbName + ".t values (3)")
			checkViews(dbName, true)
			if rename {
				tk.MustExec("drop database " + dbName)
				tk.MustExec("flashback database " + dbName + " to view_recovered_again")
				checkViews("view_recovered_again", true)
			}
		})
	}
}

func TestFlashbackSchemaMaterializedViews(t *testing.T) {
	for _, rename := range []bool{false, true} {
		t.Run(fmt.Sprintf("rename=%t", rename), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			tk.MustExec("create database mv_recover")
			tk.MustExec("use mv_recover")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("insert into t values (1), (1), (2)")
			tk.MustExec("create materialized view log on t (a)")
			tk.MustExec("create materialized view mv1 (a, cnt) as select mv_recover.t.a, count(*) from mv_recover.t group by mv_recover.t.a")
			tk.MustExec("create materialized view log on mv1 (a)")
			tk.MustExec("create materialized view mv2 (a, cnt) as select a, count(*) from mv1 group by a")
			// An unrelated database's maintenance state must remain untouched.
			tk.MustExec("create database mv_unrelated")
			tk.MustExec("create table mv_unrelated.t (a int not null)")
			tk.MustExec("create materialized view log on mv_unrelated.t (a)")
			tk.MustExec("create materialized view mv_unrelated.mv (a, cnt) as select a, count(*) from mv_unrelated.t group by a")
			stateQueries := []string{
				"select * from mysql.tidb_mview_refresh_info order by mview_id",
				"select * from mysql.tidb_mlog_purge_info order by mlog_id",
				"select * from mysql.tidb_mview_fast_refresh_source_info order by mview_id, mlog_id",
			}
			oldRefreshState := tk.MustQuery(stateQueries[0]).Rows()
			db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("mv_recover"))
			require.True(t, ok)
			started, resume := make(chan struct{}), make(chan struct{})
			var pauseOnce, resumeOnce sync.Once
			resumeDrop := func() { resumeOnce.Do(func() { close(resume) }) }
			defer resumeDrop()
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
				if jobW.Type == model.ActionDropSchema && jobW.SchemaID == db.ID {
					pauseOnce.Do(func() {
						close(started)
						<-resume
					})
				}
			})
			dropTK := testkit.NewTestKit(t, store)
			dropErr := make(chan error, 1)
			go func() { dropErr <- dropTK.ExecToErr("drop database mv_recover") }()
			select {
			case <-started:
			case <-time.After(10 * time.Second):
				t.Fatal("DROP DATABASE did not reach its first worker step")
			}
			// Advance both baselines after the DROP job's StartTS, but before it
			// starts removing the schema. Recovering the submission snapshot is stale.
			tk.MustExec("insert into t values (2), (3)")
			tk.MustExec("refresh materialized view mv1 fast")
			tk.MustExec("refresh materialized view mv2 fast")
			tk.MustExec("purge materialized view log on t")
			tk.MustExec("purge materialized view log on mv1")
			tk.MustExec("update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS = 2100000000")
			tk.MustExec("update mysql.tidb_mlog_purge_info set NEXT_PURGE_UNIX_SECONDS = 2100000000")
			require.NotEqual(t, oldRefreshState, tk.MustQuery(stateQueries[0]).Rows())
			before := make([][][]any, len(stateQueries))
			for i, sql := range stateQueries {
				before[i] = tk.MustQuery(sql).Rows()
			}
			resumeDrop()
			require.NoError(t, <-dropErr)
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep")
			recoverSQL, dbName := "flashback database mv_recover", "mv_recover"
			if rename {
				dbName = "mv_recovered"
				recoverSQL += " to " + dbName
			}
			tk.MustExec(recoverSQL)
			for i, sql := range stateQueries {
				require.Equal(t, before[i], tk.MustQuery(sql).Rows(), sql)
			}
			tk.MustExec("use " + dbName)
			tk.MustQuery("select * from mv1 order by a").Check(testkit.Rows("1 2", "2 2", "3 1"))
			tk.MustQuery("select * from mv2 order by a").Check(testkit.Rows("1 1", "2 1", "3 1"))
			tk.MustExec("insert into t values (1), (4)")
			tk.MustExec("refresh materialized view mv1 fast")
			tk.MustExec("refresh materialized view mv2 fast")
			tk.MustQuery("select * from mv1 order by a").Check(testkit.Rows("1 3", "2 2", "3 1", "4 1"))
			tk.MustQuery("select * from mv2 order by a").Check(testkit.Rows("1 1", "2 1", "3 1", "4 1"))
			tk.MustExec("refresh materialized view mv2 complete in place")
			tk.MustQuery("select * from mv2 order by a").Check(testkit.Rows("1 1", "2 1", "3 1", "4 1"))
			tk.MustExec("purge materialized view log on t")
			tk.MustExec("purge materialized view log on mv1")
		})
	}
}

func TestFlashbackSchemaMaterializedViewEscapedDefinition(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sqlMode string
		literal string
	}{
		{name: "default", literal: `'x\\y'`},
		{name: "no_backslash_escapes_and_ansi_quotes", sqlMode: "NO_BACKSLASH_ESCAPES,ANSI_QUOTES", literal: `'x\y'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			tk.MustExec("create database mv_recover_escaped")
			tk.MustExec("use mv_recover_escaped")
			tk.MustExec("create table t (a int not null, s varchar(20) not null)")
			tk.MustExec("create materialized view log on t (a, s)")
			tk.MustExec("set sql_mode = '" + tc.sqlMode + "'")
			definitionSQLMode := tk.Session().GetSessionVars().SQLMode
			tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from mv_recover_escaped.t where s = " + tc.literal + " group by a")
			tk.MustExec("create view v as select a from mv_recover_escaped.t where s = " + tc.literal)
			tk.MustExec("set sql_mode = default")
			// Include a row matching the incorrectly doubled literal as well.
			tk.MustExec("insert into t values (1, x'785c79'), (2, x'785c5c79')")
			tk.MustExec("refresh materialized view mv fast")
			tk.MustQuery("select * from mv").Check(testkit.Rows("1 1"))

			dbName := "mv_recover_escaped"
			for i, newName := range []string{"mv_recovered_escaped", "mv_recovered_escaped_again"} {
				tk.MustExec("drop database " + dbName)
				tk.MustExec("flashback database " + dbName + " to " + newName)
				dbName = newName
				tk.MustExec("use " + dbName)
				mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
				require.NoError(t, err)
				require.Equal(t, definitionSQLMode, mv.Meta().MaterializedView.DefinitionSQLMode)
				tk.MustQuery("select * from mv").Check(testkit.Rows(fmt.Sprintf("1 %d", i+1)))
				tk.MustExec("insert into t values (1, x'785c79'), (2, x'785c5c79')")
				tk.MustExec("refresh materialized view mv fast")
				rows := testkit.Rows(fmt.Sprintf("1 %d", i+2))
				tk.MustQuery("select * from mv").Check(rows)
				tk.MustQuery("select a, count(*) from v group by a").Check(rows)
			}
		})
	}
}

func TestFlashbackSchemaMaterializedViewLog(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_mview_enable=on")
	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	tk.MustExec("create database mlog_recover")
	tk.MustExec("use mlog_recover")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("purge materialized view log on t")
	tk.MustExec("insert into t values (2)")
	const stateSQL = "select * from mysql.tidb_mlog_purge_info order by mlog_id"
	before := tk.MustQuery(stateSQL).Rows()
	tk.MustExec("drop database mlog_recover")
	tk.MustExec("flashback database mlog_recover")
	require.Equal(t, before, tk.MustQuery(stateSQL).Rows())
	tk.MustExec("use mlog_recover")
	tk.MustExec("insert into t values (3)")
	tk.MustQuery("select a from `$mlog$t` order by a").Check(testkit.Rows("2", "3"))
	tk.MustExec("purge materialized view log on t")
	tk.MustQuery("select count(*) from `$mlog$t`").Check(testkit.Rows("0"))
}

func TestFlashbackSchemaMaterializedViewAtomicity(t *testing.T) {
	for _, jobUpdateError := range []bool{false, true} {
		t.Run(fmt.Sprintf("job_update_error=%t", jobUpdateError), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			tk.MustExec("create database mv_recover_atomic")
			tk.MustExec("use mv_recover_atomic")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("insert into t values (1)")
			tk.MustExec("create materialized view log on t (a)")
			tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from t group by a")
			stateQueries := []string{
				"select * from mysql.tidb_mview_refresh_info order by mview_id",
				"select * from mysql.tidb_mlog_purge_info order by mlog_id",
				"select * from mysql.tidb_mview_fast_refresh_source_info order by mview_id, mlog_id",
			}
			before := make([][][]any, len(stateQueries))
			for i, sql := range stateQueries {
				before[i] = tk.MustQuery(sql).Rows()
			}
			tk.MustExec("drop database mv_recover_atomic")
			var injected bool
			if jobUpdateError {
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdateJobToTable", func(job *model.Job, err *error) {
					if job.Type == model.ActionRecoverSchema && job.IsDone() && !injected {
						injected = true
						*err = errors.New("injected recover schema job update error")
					}
				})
			} else {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockRecoverSchemaMaterializedViewInfoError", `1*return("injected recover schema maintenance error")`)
				observer := testkit.NewTestKit(t, store)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
					if job.Type == model.ActionRecoverSchema {
						injected = true
						for _, sql := range stateQueries {
							observer.MustQuery(sql).Check(testkit.Rows())
						}
						observer.MustQuery("show databases like 'mv_recover_atomic'").Check(testkit.Rows())
					}
				})
			}
			tk.MustExec("flashback database mv_recover_atomic")
			require.True(t, injected)
			for i, sql := range stateQueries {
				require.Equal(t, before[i], tk.MustQuery(sql).Rows(), sql)
			}
			tk.MustExec("use mv_recover_atomic")
			tk.MustExec("insert into t values (2)")
			tk.MustExec("refresh materialized view mv fast")
			tk.MustQuery("select * from mv order by a").Check(testkit.Rows("1 1", "2 1"))
		})
	}
}

func TestFlashbackSchemaMaterializedViewLogBaseline(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_mview_enable=on")
	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	tk.MustExec("create database mv_recover_baseline")
	tk.MustExec("use mv_recover_baseline")
	tk.MustExec("create table t (a int not null)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv1 (a, cnt) as select a, count(*) from t group by a")
	tk.MustExec("create materialized view log on mv1 (a)")
	tk.MustExec("create materialized view mv2 (a, cnt) as select a, count(*) from mv1 group by a")
	// Cutover replaces the parent's log. The child's old baseline must survive
	// recovery so FAST still rejects it until a COMPLETE refresh establishes a new one.
	tk.MustExec("refresh materialized view mv1 complete out of place")
	const sourcesSQL = "select * from mysql.tidb_mview_fast_refresh_source_info order by mview_id, mlog_id"
	before := tk.MustQuery(sourcesSQL).Rows()
	require.True(t, exeerrors.ErrMVRefreshLogBaselineChanged.Equal(tk.ExecToErr("refresh materialized view mv2 fast")))
	tk.MustExec("drop database mv_recover_baseline")
	tk.MustExec("flashback database mv_recover_baseline")
	require.Equal(t, before, tk.MustQuery(sourcesSQL).Rows())
	tk.MustExec("use mv_recover_baseline")
	require.True(t, exeerrors.ErrMVRefreshLogBaselineChanged.Equal(tk.ExecToErr("refresh materialized view mv2 fast")))
	tk.MustExec("refresh materialized view mv2 complete in place")
	tk.MustExec("insert into t values (2)")
	tk.MustExec("refresh materialized view mv1 fast")
	tk.MustExec("refresh materialized view mv2 fast")
	tk.MustQuery("select * from mv2 order by a").Check(testkit.Rows("1 1", "2 1"))
}

func TestFlashbackSchemaMaterializedViewMissingMaintenance(t *testing.T) {
	for _, table := range []string{"tidb_mview_refresh_info", "tidb_mlog_purge_info", "tidb_mview_fast_refresh_source_info"} {
		t.Run(table, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			tk.MustExec("create database mv_recover_missing")
			tk.MustExec("use mv_recover_missing")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("create materialized view log on t (a)")
			tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from t group by a")
			tk.MustExec("delete from mysql." + table)
			tk.MustExec("drop database mv_recover_missing")
			err := tk.ExecToErr("flashback database mv_recover_missing")
			require.ErrorContains(t, err, "maintenance records missing from mysql."+table)
			tk.MustQuery("show databases like 'mv_recover_missing'").Check(testkit.Rows())
			for _, stateTable := range []string{"tidb_mview_refresh_info", "tidb_mlog_purge_info", "tidb_mview_fast_refresh_source_info"} {
				tk.MustQuery("select count(*) from mysql." + stateTable).Check(testkit.Rows("0"))
			}
		})
	}
}

// mockGC is used to make GC work in the test environment.
func mockGC(tk *testkit.TestKit) (string, string, string, func()) {
	originGC := ddlutil.IsEmulatorGCEnable()
	resetGC := func() {
		if originGC {
			ddlutil.EmulatorGCEnable()
		} else {
			ddlutil.EmulatorGCDisable()
		}
	}

	// disable emulator GC.
	// Otherwise emulator GC will delete table record as soon as possible after execute drop table ddl.
	ddlutil.EmulatorGCDisable()
	timeBeforeDrop := time.Now().Add(0 - 48*60*60*time.Second).Format(tikvutil.GCTimeFormat)
	timeAfterDrop := time.Now().Add(48 * 60 * 60 * time.Second).Format(tikvutil.GCTimeFormat)
	safePointSQL := `INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '%[1]s', '')
			       ON DUPLICATE KEY
			       UPDATE variable_value = '%[1]s'`
	// clear GC variables first.
	tk.MustExec("delete from mysql.tidb where variable_name in ( 'tikv_gc_safe_point','tikv_gc_enable' )")
	return timeBeforeDrop, timeAfterDrop, safePointSQL, resetGC
}

func TestFlashbackClusterWithManyDBs(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	timeBeforeDrop, _, safePointSQL, resetGC := mockGC(tk)
	defer resetGC()

	// Set GC safe point.
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	backup := kv.TxnEntrySizeLimit.Load()
	kv.TxnEntrySizeLimit.Store(50000)
	t.Cleanup(func() {
		kv.TxnEntrySizeLimit.Store(backup)
	})

	tk.MustExec("set @@global.tidb_ddl_error_count_limit = 2")
	tk.MustExec("set @@global.tidb_enable_fast_create_table=ON")

	var wg sync.WaitGroup
	dbPerWorker := 10
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk2 := testkit.NewTestKit(t, store)
			for j := range dbPerWorker {
				dbName := fmt.Sprintf("db_%d", i*dbPerWorker+j)
				tk2.MustExec(fmt.Sprintf("create database %s", dbName))
			}
		}()
	}

	wg.Wait()
	var flashbackTs time.Time
	require.Eventually(t, func() bool {
		ts, err := store.CurrentVersion(oracle.GlobalTxnScope)
		if err != nil {
			return false
		}
		flashbackTs = oracle.GetTimeFromTS(ts.Ver)
		sql := fmt.Sprintf("select count(*) from mysql.tidb_ddl_job as of timestamp '%s'", flashbackTs)
		return tk.MustQuery(sql).Rows()[0][0] == "0"
	}, 5*time.Second, 10*time.Millisecond)

	injectSafeTS := oracle.GoTimeToTS(flashbackTs.Add(10 * time.Second))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS))

	// this test will fail before the fix, because the DDL job KV entry is too large.
	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", flashbackTs))
}
