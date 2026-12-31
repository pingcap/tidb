// Copyright 2023 PingCAP, Inc.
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

package brietest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/br/pkg/logutil"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

func makeTempDirForBackup(t *testing.T) string {
	baseDir := os.TempDir()
	if envDir := os.Getenv("BRIETEST_TMPDIR"); envDir != "" {
		// Ensure the base directory exists
		require.NoError(t, os.MkdirAll(envDir, 0755))
		baseDir = envDir
	}
	d, err := os.MkdirTemp(baseDir, "briesql-*")
	require.NoError(t, err)
	t.Cleanup(func() {
		os.RemoveAll(d)
	})
	return d
}

func TestRestoreReadOnlyDatabaseWithGlobalIndex(t *testing.T) {
	for _, tc := range []struct {
		name      string
		interrupt bool
	}{
		{name: "initial_restore"},
		{name: "checkpoint_retry", interrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := initTestKit(t)
			cleanupRestoreRegistry(tk)
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
			db := "br_read_only_" + tc.name
			table := db + ".t"
			tk.MustExec("CREATE DATABASE " + db)
			t.Cleanup(func() {
				cleanupRestoreRegistry(tk)
				if len(tk.MustQuery("SELECT 1 FROM information_schema.schemata WHERE schema_name = '"+db+"'").Rows()) > 0 {
					tk.MustExec("ALTER DATABASE " + db + " READ ONLY = 0")
					tk.MustExec("DROP DATABASE " + db)
				}
			})
			tk.MustExec("CREATE TABLE " + table + ` (id INT PRIMARY KEY CLUSTERED, a INT, KEY idx(a) GLOBAL)
				PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)`)
			tk.MustExec("INSERT INTO " + table + " VALUES (1, 1), (11, 2)")
			tk.MustExec("ALTER DATABASE " + db + " READ ONLY = 1")

			storage := "'local://" + strings.ReplaceAll(makeTempDirForBackup(t), "'", "''") + "'"
			tk.MustQuery("BACKUP DATABASE " + db + " TO " + storage)
			tk.MustExec("ALTER DATABASE " + db + " READ ONLY = 0")
			tk.MustExec("DROP DATABASE " + db)

			restoreSQL := "RESTORE DATABASE " + db + " FROM " + storage
			if tc.interrupt {
				const failBeforeCreate = "github.com/pingcap/tidb/br/pkg/restore/indexrepair/failed-before-create-ingest-index"
				testfailpoint.Enable(t, failBeforeCreate, "return(true)")
				rs, err := tk.Exec(restoreSQL)
				require.NoError(t, err)
				_, err = session.GetRows4Test(context.Background(), tk.Session(), rs)
				require.NoError(t, rs.Close())
				require.ErrorContains(t, err, "failed before create ingest index")
				testfailpoint.Disable(t, failBeforeCreate)
				tk.MustQuery("SHOW CREATE DATABASE " + db).CheckContain("READ ONLY = 1")
				tk.MustQuery("SHOW INDEX FROM " + table + " WHERE Key_name = 'idx'").Check(testkit.Rows())
			}
			tk.MustQuery(restoreSQL)
			tk.MustQuery("SHOW CREATE DATABASE " + db).CheckContain("READ ONLY = 1")
			tk.MustGetErrCode("INSERT INTO "+table+" VALUES (2, 3)", 3989)
			tk.MustExec("SET tidb_enable_fast_table_check=0")
			tk.MustExec("ADMIN CHECK TABLE " + table)
			tk.MustQuery("SELECT id, a FROM " + table + " FORCE INDEX(idx) ORDER BY id").Check(testkit.Rows("1 1", "11 2"))
		})
	}
}

func TestShowBackupQuery(t *testing.T) {
	tk := initTestKit(t)
	executor.ResetGlobalBRIEQueueForTest()
	tmp := makeTempDirForBackup(t)
	sqlTmp := strings.ReplaceAll(tmp, "'", "''")

	logutil.OverrideLevelForTest(t, zapcore.ErrorLevel)
	tk.MustExec("use test;")
	tk.MustExec("create table foo(pk int primary key auto_increment, v varchar(255));")
	tk.MustExec("insert into foo(v) values " + strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",") + ";")
	backupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s'", sqlTmp)
	_ = tk.MustQuery(backupQuery)
	// NOTE: we assume a auto-increamental ID here.
	// once we implement other ID allocation, we may have to change this case.
	res := tk.MustQuery("show br job query 1;")
	fmt.Println(res.Rows())
	res.CheckContain(backupQuery)

	tk.MustExec("drop table foo;")
	restoreQuery := fmt.Sprintf("RESTORE TABLE `test`.`foo` FROM 'local://%s'", sqlTmp)
	tk.MustQuery(restoreQuery)
	res = tk.MustQuery("show br job query 2;")
	tk.MustExec("drop table foo;")
	res.CheckContain(restoreQuery)
}

func TestShowBackupQueryRedact(t *testing.T) {
	tk := initTestKit(t)

	executor.ResetGlobalBRIEQueueForTest()
	failpoint.Enable("github.com/pingcap/tidb/pkg/executor/block-on-brie", "return")
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/block-on-brie")
	ch := make(chan any)
	go func() {
		tk := testkit.NewTestKit(t, tk.Session().GetStore())
		err := tk.QueryToErr("backup database * to 's3://nonexist/real?endpoint=http://127.0.0.1&access-key=notleaked&secret-access-key=notleaked'")
		require.Error(t, err)
		close(ch)
	}()

	check := func() bool {
		res := tk.MustQuery("show br job query 1;")
		rs := res.Rows()
		if len(rs) == 0 {
			return false
		}
		theItem := rs[0][0].(string)
		if strings.Contains(theItem, "secret-access-key") {
			t.Fatalf("The secret key not redacted: %q", theItem)
		}
		fmt.Println(theItem)
		res.CheckContain("BACKUP DATABASE * TO 's3://nonexist/real'")
		return true
	}
	require.Eventually(t, check, 5*time.Second, 1*time.Second)
	tk.MustExec("cancel br job 1;")
	// Make sure the background job returns.
	// So `goleak` would be happy.
	<-ch
}

func TestCancel(t *testing.T) {
	testCases := []struct {
		name         string
		query        string
		showQuery    string
		kill         bool
		expectedCode int
	}{
		{
			name:         "cancel backup",
			query:        "backup database * to 'noop://'",
			showQuery:    "show backups",
			expectedCode: int(exeerrors.ErrBRIEBackupFailed.Code()),
		},
		{
			name:         "cancel restore",
			query:        "restore database * from 'noop://'",
			showQuery:    "show restores",
			expectedCode: int(exeerrors.ErrBRIERestoreFailed.Code()),
		},
		{
			name:         "kill backup",
			query:        "backup database * to 'noop://'",
			showQuery:    "show backups",
			kill:         true,
			expectedCode: int(exeerrors.ErrQueryInterrupted.Code()),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			controlTK := initTestKit(t)
			executor.ResetGlobalBRIEQueueForTest()
			t.Cleanup(executor.ResetGlobalBRIEQueueForTest)
			controlTK.MustExec("use test")

			taskBlocked := make(chan struct{})
			resumeTask := make(chan struct{})
			releaseTask := func() {
				select {
				case <-resumeTask:
				default:
					close(resumeTask)
				}
			}
			t.Cleanup(releaseTask)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/beforeRunBRIETask", func() {
				close(taskBlocked)
				<-resumeTask
			})

			taskTK := testkit.NewTestKit(t, controlTK.Session().GetStore())
			taskTK.MustExec("use test")
			errCh := make(chan error, 1)
			go func() {
				errCh <- taskTK.QueryToErr(testCase.query)
			}()

			select {
			case <-taskBlocked:
			case <-time.After(5 * time.Second):
				t.Fatal("BRIE task did not reach the execution hook")
			}
			if testCase.kill {
				taskTK.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
			} else {
				controlTK.MustExec("cancel br job 1")
			}
			require.Eventually(t, func() bool {
				rows := controlTK.MustQuery(testCase.showQuery).Rows()
				return len(rows) == 1 && strings.Contains(rows[0][2].(string), "Canceled")
			}, 5*time.Second, 10*time.Millisecond)
			releaseTask()

			var err error
			select {
			case err = <-errCh:
			case <-time.After(5 * time.Second):
				t.Fatal("BRIE task did not return after cancellation")
			}
			require.Error(t, err)
			cause, ok := errors.Cause(err).(*terror.Error)
			require.True(t, ok, "%T", errors.Cause(err))
			require.Equal(t, testCase.expectedCode, int(terror.ToSQLError(cause).Code))
		})
	}
}

func TestExistedTables(t *testing.T) {
	tk := initTestKit(t)
	tmp := makeTempDirForBackup(t)
	sqlTmp := strings.ReplaceAll(tmp, "'", "''")
	executor.ResetGlobalBRIEQueueForTest()
	tk.MustExec("use test;")
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("create table %s(pk int primary key auto_increment, v varchar(255));", tableName))
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// full backup
	done := make(chan struct{})
	go func() {
		defer close(done)
		backupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s/full'", sqlTmp)
		_ = tk.MustQuery(backupQuery)
	}()
	select {
	case <-time.After(20 * time.Second):
		t.Fatal("Backup operation exceeded")
	case <-done:
	}

	done = make(chan struct{})
	go func() {
		defer close(done)
		restoreQuery := fmt.Sprintf("RESTORE DATABASE * FROM 'local://%s/full'", sqlTmp)
		res, err := tk.Exec(restoreQuery)
		require.NoError(t, err)

		_, err = session.ResultSetToStringSlice(context.Background(), tk.Session(), res)
		require.ErrorContains(t, err, "table already exists")
	}()
	select {
	case <-time.After(20 * time.Second):
		t.Fatal("Restore operation exceeded")
	case <-done:
	}

	// db level backup
	done = make(chan struct{})
	go func() {
		defer close(done)
		backupQuery := fmt.Sprintf("BACKUP DATABASE test TO 'local://%s/db'", sqlTmp)
		_ = tk.MustQuery(backupQuery)
	}()
	select {
	case <-time.After(20 * time.Second):
		t.Fatal("Backup operation exceeded")
	case <-done:
	}

	done = make(chan struct{})
	go func() {
		defer close(done)
		restoreQuery := fmt.Sprintf("Restore DATABASE test FROM 'local://%s/db'", sqlTmp)
		res, err := tk.Exec(restoreQuery)
		require.NoError(t, err)

		_, err = session.ResultSetToStringSlice(context.Background(), tk.Session(), res)
		require.ErrorContains(t, err, "table already exists")
	}()
	select {
	case <-time.After(20 * time.Second):
		t.Fatal("Restore operation exceeded")
	case <-done:
	}

	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}
}

// full backup * -> incremental backup * -> restore full backup * -> restore incremental backup *
func TestExistedTablesOfIncremental(t *testing.T) {
	tk := initTestKit(t)
	tmp := makeTempDirForBackup(t)
	sqlTmp := strings.ReplaceAll(tmp, "'", "''")
	executor.ResetGlobalBRIEQueueForTest()
	tk.MustExec("use test;")
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("create table %s(pk int primary key auto_increment, v varchar(255));", tableName))
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// full backup
	backupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s/full'", sqlTmp)
	res := tk.MustQuery(backupQuery)
	backupTs := res.Rows()[0][2].(string)

	// write incremental data
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// incremental backup
	IncrementalBackupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s/incremental' last_backup=%s", sqlTmp, backupTs)
	_ = tk.MustQuery(IncrementalBackupQuery)

	// clean up tables
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}

	// restore full backup
	restoreQuery := fmt.Sprintf("RESTORE DATABASE * FROM 'local://%s/full'", sqlTmp)
	_ = tk.MustQuery(restoreQuery)

	// restore incremental backup
	restoreIncrementalQuery := fmt.Sprintf("RESTORE DATABASE * FROM 'local://%s/incremental'", sqlTmp)
	_ = tk.MustQuery(restoreIncrementalQuery)

	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}
}

// full backup * -> incremental backup * -> restore full backup `test` -> restore incremental backup `test`
func TestExistedTablesOfIncremental_1(t *testing.T) {
	tk := initTestKit(t)
	tmp := makeTempDirForBackup(t)
	sqlTmp := strings.ReplaceAll(tmp, "'", "''")
	executor.ResetGlobalBRIEQueueForTest()
	tk.MustExec("use test;")
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("create table %s(pk int primary key auto_increment, v varchar(255));", tableName))
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// full backup
	backupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s/full'", sqlTmp)
	res := tk.MustQuery(backupQuery)
	backupTs := res.Rows()[0][2].(string)

	// write incremental data
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// incremental backup
	IncrementalBackupQuery := fmt.Sprintf("BACKUP DATABASE * TO 'local://%s/incremental' last_backup=%s", sqlTmp, backupTs)
	_ = tk.MustQuery(IncrementalBackupQuery)

	// clean up tables
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}

	// restore full backup
	restoreQuery := fmt.Sprintf("RESTORE DATABASE test FROM 'local://%s/full'", sqlTmp)
	_ = tk.MustQuery(restoreQuery)

	// restore incremental backup
	restoreIncrementalQuery := fmt.Sprintf("RESTORE DATABASE test FROM 'local://%s/incremental'", sqlTmp)
	_ = tk.MustQuery(restoreIncrementalQuery)

	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}
}

// full backup `test` -> incremental backup `test` -> restore full backup * -> restore incremental backup *
func TestExistedTablesOfIncremental_2(t *testing.T) {
	tk := initTestKit(t)
	tmp := makeTempDirForBackup(t)
	sqlTmp := strings.ReplaceAll(tmp, "'", "''")
	executor.ResetGlobalBRIEQueueForTest()
	tk.MustExec("use test;")
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("create table %s(pk int primary key auto_increment, v varchar(255));", tableName))
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// full backup
	backupQuery := fmt.Sprintf("BACKUP DATABASE test TO 'local://%s/full'", sqlTmp)
	res := tk.MustQuery(backupQuery)
	backupTs := res.Rows()[0][2].(string)

	// write incremental data
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("insert into %s(v) values %s;", tableName, strings.TrimSuffix(strings.Repeat("('hello, world'),", 100), ",")))
	}

	// incremental backup
	IncrementalBackupQuery := fmt.Sprintf("BACKUP DATABASE test TO 'local://%s/incremental' last_backup=%s", sqlTmp, backupTs)
	_ = tk.MustQuery(IncrementalBackupQuery)

	// clean up tables
	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}

	// restore full backup
	restoreQuery := fmt.Sprintf("RESTORE DATABASE * FROM 'local://%s/full'", sqlTmp)
	_ = tk.MustQuery(restoreQuery)

	// restore incremental backup
	restoreIncrementalQuery := fmt.Sprintf("RESTORE DATABASE * FROM 'local://%s/incremental'", sqlTmp)
	_ = tk.MustQuery(restoreIncrementalQuery)

	for i := range 5 {
		tableName := fmt.Sprintf("foo%d", i)
		tk.MustExec(fmt.Sprintf("drop table %s;", tableName))
	}
}
