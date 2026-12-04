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
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/stretchr/testify/require"
)

// TestModifyColumnTypeArgs test job raw args won't be updated when error occurs in `updateVersionAndTableInfo`.
func TestModifyColumnTypeArgs(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr", `return(2)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr"))
	}()

	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t_modify_column_args")
	tk.MustExec("create table t_modify_column_args(a int, unique(a))")

	err := tk.ExecToErr("alter table t_modify_column_args modify column a varchar(16)")
	require.Error(t, err)
	// error goes like `mock update version and tableInfo error,jobID=xx`
	strs := strings.Split(err.Error(), ",")
	require.Equal(t, "[ddl:-1]mock update version and tableInfo error", strs[0])

	jobID := strings.Split(strs[1], "=")[1]
	tbl := external.GetTableByName(t, tk, "test", "t_modify_column_args")
	require.Len(t, tbl.Meta().Columns, 1)
	require.Len(t, tbl.Meta().Indices, 1)

	id, err := strconv.Atoi(jobID)
	require.NoError(t, err)
	historyJob, err := ddl.GetHistoryJobByID(tk.Session(), int64(id))
	require.NoError(t, err)
	require.NotNil(t, historyJob)

	args, err := model.GetModifyColumnArgs(historyJob)
	require.NoError(t, err)
	require.NoError(t, err)
	require.Nil(t, args.ChangingColumn)
	require.Nil(t, args.ChangingIdxs)
}

func TestParallelUpdateTableReplica(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/infoschema/mockTiFlashStoreCount"))
	}()

	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database test_db_state default charset utf8 default collate utf8_bin")
	tk.MustExec("use test_db_state")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (a int);")
	tk.MustExec("alter table t1 set tiflash replica 3 location labels 'a','b';")

	tk1, tk2, ch := prepareTestControlParallelExecSQL(t, store)

	t1 := external.GetTableByName(t, tk, "test_db_state", "t1")

	var err1 error
	var err2 error
	var wg util.WaitGroupWrapper
	wg.Run(func() {
		// Mock for table tiflash replica was available.
		err1 = domain.GetDomain(tk1.Session()).DDLExecutor().UpdateTableReplicaInfo(tk1.Session(), t1.Meta().ID, true)
	})
	wg.Run(func() {
		<-ch
		// Mock for table tiflash replica was available.
		err2 = domain.GetDomain(tk2.Session()).DDLExecutor().UpdateTableReplicaInfo(tk2.Session(), t1.Meta().ID, true)
	})
	wg.Wait()
	require.NoError(t, err1)
	require.EqualError(t, err2, "[ddl:-1]the replica available status of table t1 is already updated")
}

// TestParallelFlashbackTable tests parallel flashback table.
func TestParallelFlashbackTable(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange", `return(true)`))
	defer func(originGC bool) {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange"))
		if originGC {
			ddlutil.EmulatorGCEnable()
		} else {
			ddlutil.EmulatorGCDisable()
		}
	}(ddlutil.IsEmulatorGCEnable())

	// disable emulator GC.
	// Disable emulator GC, otherwise, emulator GC will delete table record as soon as possible after executing drop table DDL.
	ddlutil.EmulatorGCDisable()
	gcTimeFormat := "20060102-15:04:05 -0700 MST"
	timeBeforeDrop := time.Now().Add(0 - 48*time.Hour).Format(gcTimeFormat)
	safePointSQL := `INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '%[1]s', '')
			       ON DUPLICATE KEY
			       UPDATE variable_value = '%[1]s'`

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	// clear GC variables first.
	tk.MustExec("delete from mysql.tidb where variable_name in ( 'tikv_gc_safe_point','tikv_gc_enable' )")
	// set GC safe point
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	// set GC enable.
	require.NoError(t, gcutil.EnableGC(tk.Session()))

	// prepare dropped table.
	tk.MustExec("create database test_db_state default charset utf8 default collate utf8_bin")
	tk.MustExec("use test_db_state")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int)")
	tk.MustExec("drop table if exists t")
	// Test parallel flashback table.
	sql1 := "flashback table t to t_flashback"
	f := func(err1, err2 error) {
		require.NoError(t, err1)
		require.EqualError(t, err2, "[schema:1050]Table 't_flashback' already exists")
	}
	testControlParallelExecSQL(t, tk, store, dom, "", sql1, sql1, f)

	// Test parallel flashback table with different name
	tk.MustExec("drop table t_flashback")
	sql1 = "flashback table t_flashback"
	sql2 := "flashback table t_flashback to t_flashback2"
	testControlParallelExecSQL(t, tk, store, dom, "", sql1, sql2, f)
}

func TestParallelFlashbackDatabase(t *testing.T) {
	for _, gcEnabled := range []bool{true, false} {
		for _, tt := range []struct {
			name         string
			secondSource string
			secondTarget string
		}{
			{name: "same database", secondSource: "rec", secondTarget: "restored"},
			{name: "same ID", secondSource: "rec", secondTarget: "restored2"},
			{name: "same name", secondSource: "rec2", secondTarget: "restored"},
		} {
			t.Run(fmt.Sprintf("%s/gc=%t", tt.name, gcEnabled), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
				t.Cleanup(resetGC)
				tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
				if gcEnabled {
					require.NoError(t, gcutil.EnableGC(tk.Session()))
				} else {
					require.NoError(t, gcutil.DisableGC(tk.Session()))
				}
				tk.MustExec("create database test_db_state")
				for i, name := range []string{"rec", "rec2"} {
					tk.MustExec("create database " + name)
					tk.MustExec("create table " + name + ".t (a int)")
					tk.MustExec(fmt.Sprintf("insert into %s.t values (%d)", name, i+1))
					tk.MustExec("drop database " + name)
				}

				tk1, tk2, queued := prepareTestControlParallelExecSQL(t, store)
				unexpectedRetries := make(chan error, 2)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
					if job.Type == model.ActionRecoverSchema && job.Error != nil && !job.IsCancelled() {
						// Fail promptly instead of retrying forever when the conflict is not terminal.
						unexpectedRetries <- job.Error
						job.State = model.JobStateCancelled
					}
				})
				var err1, err2 error
				var wg util.WaitGroupWrapper
				wg.Run(func() {
					err1 = tk1.ExecToErr("flashback database rec to restored")
				})
				wg.Run(func() {
					<-queued
					err2 = tk2.ExecToErr(fmt.Sprintf("flashback database %s to %s", tt.secondSource, tt.secondTarget))
				})
				wg.Wait()
				require.Empty(t, unexpectedRetries, "conflicting recovery must be cancelled without retrying")
				require.NoError(t, err1)
				require.EqualError(t, err2, fmt.Sprintf("[schema:1007]Can't create database '%s'; database exists", tt.secondTarget))

				// DDLJobID in the statement context is cleared when execution returns.
				rows := tk.MustQuery("admin show ddl jobs 2").Rows()
				require.Len(t, rows, 2)
				for i, row := range rows {
					jobID, err := strconv.ParseInt(row[0].(string), 10, 64)
					require.NoError(t, err)
					job, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
					require.NoError(t, err)
					require.NotNil(t, job)
					require.Equal(t, model.ActionRecoverSchema, job.Type)
					if i == 1 {
						require.Equal(t, model.JobStateSynced, job.State)
					} else {
						require.Equal(t, model.JobStateCancelled, job.State)
						require.Equal(t, model.StateNone, job.SchemaState)
					}
				}
				tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Check(testkit.Rows("0"))
				tk.MustQuery("select * from restored.t").Check(testkit.Rows("1"))
				tk.MustQuery("show databases like 'restored2'").Check(testkit.Rows())
				gcAfter, err := gcutil.CheckGCEnable(tk.Session())
				require.NoError(t, err)
				require.Equal(t, gcEnabled, gcAfter)
			})
		}
	}
}
