// Copyright 2021 PingCAP, Inc.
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

package executor_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

func newCollationDisabledBootstrapTestKit(t *testing.T) *testkit.TestKit {
	t.Helper()

	originCfg := *config.GetGlobalConfig()
	t.Cleanup(func() {
		config.StoreGlobalConfig(&originCfg)
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.NewCollationsEnabledOnFirstBootstrap = false
	})

	oldNewCollationEnabled := collate.NewCollationEnabled()
	t.Cleanup(func() {
		collate.SetNewCollationEnabledForTest(oldNewCollationEnabled)
	})
	// Keep the in-process flag aligned before bootstrap; bootstrap will reload
	// and enforce the persisted cluster value again.
	collate.SetNewCollationEnabledForTest(false)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustQuery(`SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='new_collation_enabled'`).
		Check(testkit.Rows("False"))
	require.False(t, collate.NewCollationEnabled())
	return tk
}

func TestGrantGlobal(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	// Create a new user.
	createUserSQL := `CREATE USER 'testGlobal'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	// Make sure all the global privs for new user is "N".
	for _, v := range mysql.AllDBPrivs {
		sql := fmt.Sprintf("SELECT %s FROM mysql.User WHERE User=\"testGlobal\" and host=\"localhost\";", mysql.Priv2UserCol[v])
		r := tk.MustQuery(sql)
		r.Check(testkit.Rows("N"))
	}

	// Grant each priv to the user.
	for _, v := range mysql.AllGlobalPrivs {
		sql := fmt.Sprintf("GRANT %s ON *.* TO 'testGlobal'@'localhost';", mysql.Priv2Str[v])
		tk.MustExec(sql)
		sql = fmt.Sprintf("SELECT %s FROM mysql.User WHERE User=\"testGlobal\" and host=\"localhost\"", mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("Y"))
	}

	// Create a new user.
	createUserSQL = `CREATE USER 'testGlobal1'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	tk.MustExec("GRANT ALL ON *.* TO 'testGlobal1'@'localhost';")
	// Make sure all the global privs for granted user is "Y".
	for _, v := range mysql.AllGlobalPrivs {
		sql := fmt.Sprintf("SELECT %s FROM mysql.User WHERE User=\"testGlobal1\" and host=\"localhost\"", mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("Y"))
	}
	// with grant option
	tk.MustExec("GRANT ALL ON *.* TO 'testGlobal1'@'localhost' WITH GRANT OPTION;")
	for _, v := range mysql.AllGlobalPrivs {
		sql := fmt.Sprintf("SELECT %s FROM mysql.User WHERE User=\"testGlobal1\" and host=\"localhost\"", mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("Y"))
	}
}

func TestGrantDBScope(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	// Create a new user.
	createUserSQL := `CREATE USER 'testDB'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	// Make sure all the db privs for new user is empty.
	sql := `SELECT * FROM mysql.db WHERE User="testDB" and host="localhost"`
	tk.MustQuery(sql).Check(testkit.Rows())

	// Grant each priv to the user.
	for _, v := range mysql.AllDBPrivs {
		sql := fmt.Sprintf("GRANT %s ON test.* TO 'testDB'@'localhost';", mysql.Priv2Str[v])
		tk.MustExec(sql)
		sql = fmt.Sprintf("SELECT %s FROM mysql.DB WHERE User=\"testDB\" and host=\"localhost\" and db=\"test\"", mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("Y"))
	}

	// Create a new user.
	createUserSQL = `CREATE USER 'testDB1'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	tk.MustExec("USE test;")
	tk.MustExec("GRANT ALL ON * TO 'testDB1'@'localhost';")
	// Make sure all the db privs for granted user is "Y".
	for _, v := range mysql.AllDBPrivs {
		sql := fmt.Sprintf("SELECT %s FROM mysql.DB WHERE User=\"testDB1\" and host=\"localhost\" and db=\"test\";", mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("Y"))
	}

	// Grant in wrong scope.
	err := tk.ExecToErr(` grant create user on test.* to 'testDB1'@'localhost';`)
	require.True(t, terror.ErrorEqual(err, exeerrors.ErrWrongUsage.GenWithStackByArgs("DB GRANT", "GLOBAL PRIVILEGES")))

	err = tk.ExecToErr("GRANT SUPER ON test.* TO 'testDB1'@'localhost';")
	require.True(t, terror.ErrorEqual(err, exeerrors.ErrWrongUsage.GenWithStackByArgs("DB GRANT", "NON-DB PRIVILEGES")))
}

func TestGrantDBScopeCaseInsensitiveWithNewCollationDisabled(t *testing.T) {
	tk := newCollationDisabledBootstrapTestKit(t)

	tk.MustExec(`DROP USER IF EXISTS 'testDBCase'@'%'`)
	tk.MustExec(`CREATE USER 'testDBCase'@'%' IDENTIFIED BY '123'`)

	tk.MustExec(`GRANT SELECT ON test.* TO 'testDBCase'@'%'`)
	tk.MustExec(`GRANT SELECT ON TEST.* TO 'testDBCase'@'%'`)
	tk.MustQuery(`SELECT DB, Select_priv FROM mysql.db WHERE User='testDBCase' AND Host='%' ORDER BY DB`).
		Check(testkit.Rows("test Y"))
}

func TestGrantTableScope(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	// Create a new user.
	createUserSQL := `CREATE USER 'testTbl'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	tk.MustExec(`CREATE TABLE test.test1(c1 int);`)
	// Make sure all the table privs for new user is empty.
	tk.MustQuery(`SELECT * FROM mysql.Tables_priv WHERE User="testTbl" and host="localhost" and db="test" and Table_name="test1"`).Check(testkit.Rows())

	// Grant each priv to the user.
	for _, v := range mysql.AllTablePrivs {
		sql := fmt.Sprintf("GRANT %s ON test.test1 TO 'testTbl'@'localhost';", mysql.Priv2Str[v])
		tk.MustExec(sql)
		rows := tk.MustQuery(`SELECT Table_priv FROM mysql.Tables_priv WHERE User="testTbl" and host="localhost" and db="test" and Table_name="test1";`).Rows()
		require.Len(t, rows, 1)
		row := rows[0]
		require.Len(t, rows, 1)
		p := fmt.Sprintf("%v", row[0])
		require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)
	}
	// Create a new user.
	createUserSQL = `CREATE USER 'testTbl1'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	tk.MustExec("USE test;")
	tk.MustExec(`CREATE TABLE test2(c1 int);`)
	// Grant all table scope privs.
	tk.MustExec("GRANT ALL ON test2 TO 'testTbl1'@'localhost' WITH GRANT OPTION;")
	// Make sure all the table privs for granted user are in the Table_priv set.
	for _, v := range mysql.AllTablePrivs {
		rows := tk.MustQuery(`SELECT Table_priv FROM mysql.Tables_priv WHERE User="testTbl1" and host="localhost" and db="test" and Table_name="test2";`).Rows()
		require.Len(t, rows, 1)
		row := rows[0]
		require.Len(t, rows, 1)
		p := fmt.Sprintf("%v", row[0])
		require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)
	}

	tk.MustGetErrMsg("GRANT SUPER ON test2 TO 'testTbl1'@'localhost';",
		"[executor:1144]Illegal GRANT/REVOKE command; please consult the manual to see which privileges can be used")
}

func TestGrantTableScopeCaseInsensitiveWithNewCollationDisabled(t *testing.T) {
	t.Run("table-name", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCase'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCase'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue66867_grant`)
		tk.MustExec(`CREATE TABLE test.issue66867_grant(c1 int)`)

		tk.MustExec(`GRANT SELECT ON test.issue66867_grant TO 'testTblCase'@'%'`)
		tk.MustExec(`GRANT SELECT ON test.ISSUE66867_GRANT TO 'testTblCase'@'%'`)
		tk.MustQuery(`SELECT Table_name, Table_priv FROM mysql.tables_priv WHERE User='testTblCase' AND Host='%' AND DB='test' ORDER BY Table_name`).
			Check(testkit.Rows("issue66867_grant Select"))
	})

	t.Run("schema-name", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCaseSchema'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCaseSchema'@'%'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue68406_grant`)
		tk.MustExec(`CREATE TABLE test.issue68406_grant(id int, name int)`)

		tk.MustExec(`GRANT SELECT ON TEST.issue68406_grant TO 'testTblCaseSchema'@'%'`)
		tk.MustExec(`GRANT SELECT,INSERT,UPDATE,DELETE,OPERATE VIEW ON test.issue68406_grant TO 'testTblCaseSchema'@'%'`)
		tk.MustQuery(`SELECT DB, Table_name, Table_priv FROM mysql.tables_priv WHERE User='testTblCaseSchema' AND Host='%' ORDER BY DB, Table_name`).
			Check(testkit.Rows("test issue68406_grant Select,Insert,Update,Delete,Operate View"))
		tk.MustQuery(`SHOW GRANTS FOR 'testTblCaseSchema'@'%'`).
			Check(testkit.Rows(
				"GRANT USAGE ON *.* TO `testTblCaseSchema`@`%`",
				"GRANT SELECT,INSERT,UPDATE,DELETE,OPERATE VIEW ON `test`.`issue68406_grant` TO `testTblCaseSchema`@`%`",
			))

		tkUser := testkit.NewTestKit(t, tk.Session().GetStore())
		require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "testTblCaseSchema", Hostname: "%"}, nil, nil, nil))
		tkUser.MustExec(`INSERT INTO test.issue68406_grant VALUES (1, 2)`)
		tkUser.MustQuery(`SELECT * FROM test.issue68406_grant`).Check(testkit.Rows("1 2"))
	})

	t.Run("missing-table fallback", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCaseMissing'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCaseMissing'@'%'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.missing_tbl`)

		tk.MustExec(`GRANT CREATE ON TEST.missing_tbl TO 'testTblCaseMissing'@'%'`)
		tk.MustQuery(`SELECT DB, Table_name, Table_priv FROM mysql.tables_priv WHERE User='testTblCaseMissing' AND Host='%'`).
			Check(testkit.Rows("test missing_tbl Create"))
		tk.MustQuery(`SHOW GRANTS FOR 'testTblCaseMissing'@'%'`).
			Check(testkit.Rows(
				"GRANT USAGE ON *.* TO `testTblCaseMissing`@`%`",
				"GRANT CREATE ON `test`.`missing_tbl` TO `testTblCaseMissing`@`%`",
			))
	})
}

func TestGrantColumnScope(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		store := testkit.CreateMockStore(t)

		tk := testkit.NewTestKit(t, store)
		// Create a new user.
		createUserSQL := `CREATE USER 'testCol'@'localhost' IDENTIFIED BY '123';`
		tk.MustExec(createUserSQL)
		tk.MustExec(`CREATE TABLE test.test3(c1 int, c2 int);`)

		// Make sure all the column privs for new user is empty.
		tk.MustQuery(`SELECT * FROM mysql.Columns_priv WHERE User="testCol" and host="localhost" and db="test" and Table_name="test3" and Column_name="c1"`).Check(testkit.Rows())
		tk.MustQuery(`SELECT * FROM mysql.Columns_priv WHERE User="testCol" and host="localhost" and db="test" and Table_name="test3" and Column_name="c2"`).Check(testkit.Rows())

		// Grant each priv to the user.
		for _, v := range mysql.AllColumnPrivs {
			sql := fmt.Sprintf("GRANT %s(c1) ON test.test3 TO 'testCol'@'localhost';", mysql.Priv2Str[v])
			tk.MustExec(sql)
			rows := tk.MustQuery(`SELECT Column_priv FROM mysql.Columns_priv WHERE User="testCol" and host="localhost" and db="test" and Table_name="test3" and Column_name="c1";`).Rows()
			require.Len(t, rows, 1)
			row := rows[0]
			require.Len(t, rows, 1)
			p := fmt.Sprintf("%v", row[0])
			require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)
		}

		// Create a new user.
		createUserSQL = `CREATE USER 'testCol1'@'localhost' IDENTIFIED BY '123';`
		tk.MustExec(createUserSQL)
		tk.MustExec("USE test;")
		// Grant all column scope privs.
		tk.MustExec("GRANT ALL(c2) ON test3 TO 'testCol1'@'localhost';")
		// Make sure all the column privs for granted user are in the Column_priv set.
		for _, v := range mysql.AllColumnPrivs {
			rows := tk.MustQuery(`SELECT Column_priv FROM mysql.Columns_priv WHERE User="testCol1" and host="localhost" and db="test" and Table_name="test3" and Column_name="c2";`).Rows()
			require.Len(t, rows, 1)
			row := rows[0]
			require.Len(t, rows, 1)
			p := fmt.Sprintf("%v", row[0])
			require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)
		}

		tk.MustGetErrMsg("GRANT SUPER(c2) ON test3 TO 'testCol1'@'localhost';",
			"[executor:1221]Incorrect usage of COLUMN GRANT and NON-COLUMN PRIVILEGES")
	})

	t.Run("case-insensitive schema-name with new collation disabled", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testColCaseSchema'@'%'`)
		tk.MustExec(`CREATE USER 'testColCaseSchema'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue68406_grant_col`)
		tk.MustExec(`CREATE TABLE test.issue68406_grant_col(id int, name int)`)

		tk.MustExec(`GRANT SELECT(id) ON TEST.issue68406_grant_col TO 'testColCaseSchema'@'%'`)
		tk.MustExec(`GRANT INSERT(id), UPDATE(name) ON test.issue68406_grant_col TO 'testColCaseSchema'@'%'`)
		tk.MustQuery(`SELECT DB, Table_name, Column_name, Column_priv FROM mysql.columns_priv WHERE User='testColCaseSchema' AND Host='%' ORDER BY DB, Table_name, Column_name`).
			Check(testkit.Rows(
				"test issue68406_grant_col id Select,Insert",
				"test issue68406_grant_col name Update",
			))
	})
}

func TestGrantDuplicateUserWithoutNoAutoCreateUser(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec(`SET SESSION sql_mode = ''`)
	tk.MustExec(`GRANT SELECT ON test.* TO 'dup_grant_u'@'%', 'dup_grant_u'@'%'`)

	tk.MustQuery(`SELECT User, Host FROM mysql.user WHERE User='dup_grant_u' AND Host='%'`).
		Check(testkit.Rows("dup_grant_u %"))
	tk.MustQuery(`SELECT DB, Select_priv FROM mysql.db WHERE User='dup_grant_u' AND Host='%'`).
		Check(testkit.Rows("test Y"))
}

func TestGrantRevokeStableResultMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'stable_u'@'%' IDENTIFIED BY '123'`)

	// Verify userExistsInternal drains SelectLockExec and acquires the FOR UPDATE
	// row lock both when Fix52592 forces SelectLock (disabling PointGet) and when
	// tidb_enable_ordered_result_mode (EnableStableResultMode) bypasses TryFastPlan.
	for _, tc := range []struct {
		name             string
		setupSQL         string
		expectSelectLock bool
	}{
		{
			name:             "fix52592-select-lock",
			setupSQL:         `SET SESSION tidb_opt_fix_control = '52592:ON'`,
			expectSelectLock: true,
		},
		{
			name:             "ordered-result-mode",
			setupSQL:         `SET SESSION tidb_enable_ordered_result_mode = ON`,
			expectSelectLock: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk1 := testkit.NewTestKit(t, store)
			tk2 := testkit.NewTestKit(t, store)

			tk1.MustExec(tc.setupSQL)
			tk1.MustExec(`BEGIN PESSIMISTIC`)

			if tc.expectSelectLock {
				explainRows := tk1.MustQuery(`EXPLAIN SELECT * FROM mysql.user WHERE User='stable_u' AND Host='%' FOR UPDATE`).Rows()
				require.NotEmpty(t, explainRows)
				var plan strings.Builder
				for _, row := range explainRows {
					plan.WriteString(fmt.Sprintf("%v\n", row[0]))
				}
				require.Contains(t, plan.String(), "SelectLock")
				require.NotContains(t, plan.String(), "Point_Get")
			}

			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
			exists, _, _, err := executor.UserExistsInternalForTest(ctx, tk1.Session().GetSQLExecutor(), "stable_missing", "%")
			require.NoError(t, err)
			require.False(t, exists)

			exists, _, _, err = executor.UserExistsInternalForTest(ctx, tk1.Session().GetSQLExecutor(), "stable_u", "%")
			require.NoError(t, err)
			require.True(t, exists)

			tk2.MustExec(`BEGIN PESSIMISTIC`)
			tk2.MustGetErrCode(`SELECT * FROM mysql.user WHERE User='stable_u' AND Host='%' FOR UPDATE NOWAIT`, errno.ErrLockAcquireFailAndNoWaitSet)
			tk2.MustExec(`ROLLBACK`)
			tk1.MustExec(`ROLLBACK`)

			// Once tk1 releases the lock, tk2 can acquire it.
			tk2.MustExec(`BEGIN PESSIMISTIC`)
			tk2.MustQuery(`SELECT User FROM mysql.user WHERE User='stable_u' AND Host='%' FOR UPDATE NOWAIT`).
				Check(testkit.Rows("stable_u"))
			tk2.MustExec(`ROLLBACK`)
		})
	}

	// Also verify end-to-end GRANT and REVOKE under global ordered/stable result mode.
	tk.MustExec(`SET GLOBAL tidb_enable_ordered_result_mode = ON`)
	t.Cleanup(func() {
		tk.MustExec(`SET GLOBAL tidb_enable_ordered_result_mode = OFF`)
	})

	tk.MustExec(`GRANT SELECT ON test.* TO 'stable_u'@'%'`)
	tk.MustQuery(`SELECT Select_priv FROM mysql.db WHERE User='stable_u' AND Host='%' AND DB='test'`).
		Check(testkit.Rows("Y"))

	err := tk.ExecToErr(`GRANT SELECT ON test.* TO 'stable_nonexist'@'%'`)
	require.True(t, terror.ErrorEqual(err, exeerrors.ErrCantCreateUserWithGrant))

	tk.MustExec(`REVOKE SELECT ON test.* FROM 'stable_u'@'%'`)
	tk.MustQuery(`SELECT DB FROM mysql.db WHERE User='stable_u' AND Host='%'`).
		Check(testkit.Rows())

	err = tk.ExecToErr(`REVOKE SELECT ON test.* FROM 'stable_nonexist'@'%'`)
	require.ErrorContains(t, err, "Unknown user")
}

func TestGrantRevokeCanceledContext(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'cancel_u'@'%' IDENTIFIED BY '123'`)
	tk.MustExec(`GRANT SELECT ON test.* TO 'cancel_u'@'%'`)

	// A canceled request context must abort GRANT and REVOKE during the account lookup
	// and cleanly roll back without applying privilege changes.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := tk.Session().Execute(canceledCtx, `GRANT INSERT ON test.* TO 'cancel_u'@'%'`)
	require.ErrorIs(t, err, context.Canceled)
	tk.MustQuery(`SELECT Select_priv, Insert_priv FROM mysql.db WHERE User='cancel_u' AND Host='%' AND DB='test'`).
		Check(testkit.Rows("Y N"))

	_, err = tk.Session().Execute(canceledCtx, `REVOKE SELECT ON test.* FROM 'cancel_u'@'%'`)
	require.ErrorIs(t, err, context.Canceled)
	tk.MustQuery(`SELECT Select_priv, Insert_priv FROM mysql.db WHERE User='cancel_u' AND Host='%' AND DB='test'`).
		Check(testkit.Rows("Y N"))

	// Request context cancellation must also interrupt a FOR UPDATE lock wait inside
	// userExistsInternal in both PointGet and SelectLock (ordered result mode) paths.
	tkLock := testkit.NewTestKit(t, store)
	tkLock.MustExec(`BEGIN PESSIMISTIC`)
	tkLock.MustQuery(`SELECT User FROM mysql.user WHERE User='cancel_u' AND Host='%' FOR UPDATE`).
		Check(testkit.Rows("cancel_u"))

	for _, orderedMode := range []string{"OFF", "ON"} {
		tkWait := testkit.NewTestKit(t, store)
		tkWait.MustExec(`SET SESSION tidb_enable_ordered_result_mode = ` + orderedMode)
		tkWait.MustExec(`BEGIN PESSIMISTIC`)

		waitCtx, waitCancel := context.WithCancel(context.Background())
		timer := time.AfterFunc(200*time.Millisecond, waitCancel)
		lookupCtx := kv.WithInternalSourceType(waitCtx, kv.InternalTxnPrivilege)
		start := time.Now()
		exists, _, _, err := executor.UserExistsInternalForTest(lookupCtx, tkWait.Session().GetSQLExecutor(), "cancel_u", "%")
		timer.Stop()
		waitCancel()
		require.ErrorIs(t, err, context.Canceled, "orderedMode=%s", orderedMode)
		require.False(t, exists, "orderedMode=%s", orderedMode)
		require.Less(t, time.Since(start), 5*time.Second, "orderedMode=%s", orderedMode)

		tkWait.MustExec(`ROLLBACK`)
	}

	// Releasing the lock allows both GRANT and REVOKE to succeed cleanly.
	tkLock.MustExec(`ROLLBACK`)
	tk.MustExec(`GRANT INSERT ON test.* TO 'cancel_u'@'%'`)
	tk.MustExec(`REVOKE SELECT ON test.* FROM 'cancel_u'@'%'`)
	tk.MustQuery(`SELECT Select_priv, Insert_priv FROM mysql.db WHERE User='cancel_u' AND Host='%' AND DB='test'`).
		Check(testkit.Rows("N Y"))
}
