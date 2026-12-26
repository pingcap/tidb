// Copyright 2017 PingCAP, Inc.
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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestRevokeGlobal(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	_, err := tk.Exec(`REVOKE ALL PRIVILEGES ON *.* FROM 'nonexistuser'@'host'`)
	require.Error(t, err)

	// Create a new user.
	createUserSQL := `CREATE USER 'testGlobalRevoke'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	grantPrivSQL := `GRANT ALL PRIVILEGES ON *.* to 'testGlobalRevoke'@'localhost';`
	tk.MustExec(grantPrivSQL)

	// Make sure all the global privs for new user is "Y".
	for _, v := range mysql.AllDBPrivs {
		sql := fmt.Sprintf(`SELECT %s FROM mysql.User WHERE User="testGlobalRevoke" and host="localhost";`, mysql.Priv2UserCol[v])
		r := tk.MustQuery(sql)
		r.Check(testkit.Rows("Y"))
	}

	// Revoke each priv from the user.
	for _, v := range mysql.AllGlobalPrivs {
		sql := fmt.Sprintf("REVOKE %s ON *.* FROM 'testGlobalRevoke'@'localhost';", mysql.Priv2Str[v])
		tk.MustExec(sql)
		sql = fmt.Sprintf(`SELECT %s FROM mysql.User WHERE User="testGlobalRevoke" and host="localhost"`, mysql.Priv2UserCol[v])
		tk.MustQuery(sql).Check(testkit.Rows("N"))
	}
}

func TestRevokeDBScope(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Create a new user.
	tk.MustExec(`CREATE USER 'testDBRevoke'@'localhost' IDENTIFIED BY '123';`)
	tk.MustExec(`GRANT ALL ON test.* TO 'testDBRevoke'@'localhost';`)

	_, err := tk.Exec(`REVOKE ALL PRIVILEGES ON nonexistdb.* FROM 'testDBRevoke'@'localhost'`)
	require.Error(t, err)

	// Revoke each priv from the user.
	for _, v := range mysql.AllDBPrivs {
		check := fmt.Sprintf(`SELECT %s FROM mysql.DB WHERE User="testDBRevoke" and host="localhost" and db="test"`, mysql.Priv2UserCol[v])
		sql := fmt.Sprintf("REVOKE %s ON test.* FROM 'testDBRevoke'@'localhost';", mysql.Priv2Str[v])

		tk.MustQuery(check).Check(testkit.Rows("Y"))
		tk.MustExec(sql)
		if v == mysql.AllDBPrivs[len(mysql.AllDBPrivs)-1] {
			// When all privileges are set to 'N', then the record should be removed as well.
			// https://github.com/pingcap/tidb/issues/38363
			tk.MustQuery(check).Check(testkit.Rows())
		} else {
			tk.MustQuery(check).Check(testkit.Rows("N"))
		}
	}
}

func TestRevokeDBScopeCaseInsensitiveWithNewCollationDisabled(t *testing.T) {
	tk := newCollationDisabledBootstrapTestKit(t)

	tk.MustExec(`DROP USER IF EXISTS 'testDBCaseRevoke'@'%'`)
	tk.MustExec(`CREATE USER 'testDBCaseRevoke'@'%' IDENTIFIED BY '123'`)

	tk.MustExec(`GRANT SELECT ON test.* TO 'testDBCaseRevoke'@'%'`)
	tk.MustExec(`REVOKE SELECT ON TEST.* FROM 'testDBCaseRevoke'@'%'`)
	tk.MustQuery(`SELECT DB FROM mysql.db WHERE User='testDBCaseRevoke' AND Host='%'`).
		Check(testkit.Rows())
}

func TestRevokeTableScope(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Create a new user.
	tk.MustExec(`CREATE USER 'testTblRevoke'@'localhost' IDENTIFIED BY '123';`)
	tk.MustExec(`CREATE TABLE test.test1(c1 int);`)
	tk.MustExec(`GRANT ALL PRIVILEGES ON test.test1 TO 'testTblRevoke'@'localhost';`)

	_, err := tk.Exec(`REVOKE ALL PRIVILEGES ON test.nonexisttable FROM 'testTblRevoke'@'localhost'`)
	require.Error(t, err)

	// Make sure all the table privs for new user is Y.
	res := tk.MustQuery(`SELECT Table_priv FROM mysql.tables_priv WHERE User="testTblRevoke" and host="localhost" and db="test" and Table_name="test1"`)
	res.Check(testkit.Rows("Select,Insert,Update,Delete,Create,Drop,Index,Alter,Create View,Show View,Operate View,Trigger,References"))

	// Revoke each priv from the user.
	for index, v := range mysql.AllTablePrivs {
		sql := fmt.Sprintf("REVOKE %s ON test.test1 FROM 'testTblRevoke'@'localhost';", mysql.Priv2Str[v])
		tk.MustExec(sql)
		rows := tk.MustQuery(`SELECT Table_priv FROM mysql.tables_priv WHERE User="testTblRevoke" and host="localhost" and db="test" and Table_name="test1";`).Rows()
		if index < len(mysql.AllTablePrivs)-1 {
			require.Len(t, rows, 1)
			row := rows[0]
			require.Len(t, row, 1)
			op := v.SetString()
			found := slices.Contains(executor.SetFromString(fmt.Sprintf("%s", row[0])), op)
			require.False(t, found, "%s", mysql.Priv2SetStr[v])
		} else {
			//delete row when last prv , updated by issue #38421
			require.Len(t, rows, 0)
		}
	}

	// Revoke all table scope privs.
	tk.MustExec(`GRANT ALL PRIVILEGES ON test.test1 TO 'testTblRevoke'@'localhost';`)
	tk.MustExec("REVOKE ALL ON test.test1 FROM 'testTblRevoke'@'localhost';")
	//delete row when last prv , updated by issue #38421
	rows := tk.MustQuery(`SELECT Table_priv FROM mysql.Tables_priv WHERE User="testTblRevoke" and host="localhost" and db="test" and Table_name="test1"`).Rows()
	require.Len(t, rows, 0)
}

func TestRevokeTableScopeCaseInsensitiveWithNewCollationDisabled(t *testing.T) {
	t.Run("table-name", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCaseRevoke'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCaseRevoke'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue66867_revoke`)
		tk.MustExec(`CREATE TABLE test.issue66867_revoke(c1 int)`)

		tk.MustExec(`GRANT SELECT ON test.issue66867_revoke TO 'testTblCaseRevoke'@'%'`)
		tk.MustExec(`REVOKE SELECT ON test.ISSUE66867_REVOKE FROM 'testTblCaseRevoke'@'%'`)
		tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='testTblCaseRevoke' AND Host='%' AND DB='test'`).
			Check(testkit.Rows())
	})

	t.Run("schema-name", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCaseSchemaRevoke'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCaseSchemaRevoke'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue68406_revoke`)
		tk.MustExec(`CREATE TABLE test.issue68406_revoke(c1 int)`)

		tk.MustExec(`GRANT SELECT ON test.issue68406_revoke TO 'testTblCaseSchemaRevoke'@'%'`)
		tk.MustExec(`REVOKE SELECT ON TEST.issue68406_revoke FROM 'testTblCaseSchemaRevoke'@'%'`)
		tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='testTblCaseSchemaRevoke' AND Host='%' AND DB='test'`).
			Check(testkit.Rows())
	})

	t.Run("missing-table fallback", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testTblCaseMissingRevoke'@'%'`)
		tk.MustExec(`CREATE USER 'testTblCaseMissingRevoke'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue68406_missing_revoke`)
		tk.MustExec(`CREATE TABLE test.issue68406_missing_revoke(c1 int)`)

		tk.MustExec(`GRANT SELECT ON test.issue68406_missing_revoke TO 'testTblCaseMissingRevoke'@'%'`)
		tk.MustExec(`DROP TABLE test.issue68406_missing_revoke`)
		tk.MustExec(`REVOKE SELECT ON TEST.issue68406_missing_revoke FROM 'testTblCaseMissingRevoke'@'%'`)
		tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='testTblCaseMissingRevoke' AND Host='%' AND DB='test'`).
			Check(testkit.Rows())
	})
}

func TestRevokeColumnScope(t *testing.T) {
	t.Run("basic", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		// Create a new user.
		tk.MustExec(`CREATE USER 'testColRevoke'@'localhost' IDENTIFIED BY '123';`)
		tk.MustExec(`CREATE TABLE test.test3(c1 int, c2 int);`)
		tk.MustQuery(`SELECT * FROM mysql.Columns_priv WHERE User="testColRevoke" and host="localhost" and db="test" and Table_name="test3" and Column_name="c2"`).Check(testkit.Rows())

		// Grant and Revoke each priv on the user.
		for _, v := range mysql.AllColumnPrivs {
			grantSQL := fmt.Sprintf("GRANT %s(c1) ON test.test3 TO 'testColRevoke'@'localhost';", mysql.Priv2Str[v])
			revokeSQL := fmt.Sprintf("REVOKE %s(c1) ON test.test3 FROM 'testColRevoke'@'localhost';", mysql.Priv2Str[v])
			checkSQL := `SELECT Column_priv FROM mysql.Columns_priv WHERE User="testColRevoke" and host="localhost" and db="test" and Table_name="test3" and Column_name="c1"`

			tk.MustExec(grantSQL)
			rows := tk.MustQuery(checkSQL).Rows()
			require.Len(t, rows, 1)
			row := rows[0]
			require.Len(t, row, 1)
			p := fmt.Sprintf("%v", row[0])
			require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)

			tk.MustExec(revokeSQL)
			//delete row when last prv , updated by issue #38421
			rows = tk.MustQuery(checkSQL).Rows()
			require.Len(t, rows, 0)
		}

		// Create a new user.
		tk.MustExec("CREATE USER 'testCol1Revoke'@'localhost' IDENTIFIED BY '123';")
		tk.MustExec("USE test;")
		// Grant all column scope privs.
		tk.MustExec("GRANT ALL(c2) ON test3 TO 'testCol1Revoke'@'localhost';")
		// Make sure all the column privs for granted user are in the Column_priv set.
		for _, v := range mysql.AllColumnPrivs {
			rows := tk.MustQuery(`SELECT Column_priv FROM mysql.Columns_priv WHERE User="testCol1Revoke" and host="localhost" and db="test" and Table_name="test3" and Column_name="c2";`).Rows()
			require.Len(t, rows, 1)
			row := rows[0]
			require.Len(t, row, 1)
			p := fmt.Sprintf("%v", row[0])
			require.Greater(t, strings.Index(p, mysql.Priv2SetStr[v]), -1)
		}
		tk.MustExec("REVOKE ALL(c2) ON test3 FROM 'testCol1Revoke'@'localhost'")
		//delete row when last prv , updated by issue #38421
		rows := tk.MustQuery(`SELECT Column_priv FROM mysql.Columns_priv WHERE User="testCol1Revoke" and host="localhost" and db="test" and Table_name="test3"`).Rows()
		require.Len(t, rows, 0)
	})

	t.Run("case-insensitive schema-name with new collation disabled", func(t *testing.T) {
		tk := newCollationDisabledBootstrapTestKit(t)

		tk.MustExec(`DROP USER IF EXISTS 'testColCaseSchemaRevoke'@'%'`)
		tk.MustExec(`CREATE USER 'testColCaseSchemaRevoke'@'%' IDENTIFIED BY '123'`)
		tk.MustExec(`DROP TABLE IF EXISTS test.issue68406_revoke_col`)
		tk.MustExec(`CREATE TABLE test.issue68406_revoke_col(id int, name int)`)

		tk.MustExec(`GRANT SELECT(id) ON test.issue68406_revoke_col TO 'testColCaseSchemaRevoke'@'%'`)
		tk.MustExec(`REVOKE SELECT(id) ON TEST.issue68406_revoke_col FROM 'testColCaseSchemaRevoke'@'%'`)
		tk.MustQuery(`SELECT Column_name FROM mysql.columns_priv WHERE User='testColCaseSchemaRevoke' AND Host='%' AND DB='test' AND Table_name='issue68406_revoke_col'`).
			Check(testkit.Rows())
	})
}

func TestRevokeScopedUsage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec(`CREATE DATABASE IF NOT EXISTS usage_db`)
	tk.MustExec(`CREATE TABLE usage_db.t1 (c1 int)`)
	tk.MustExec(`CREATE USER 'u_usage'@'localhost'`)

	// DB-scoped GRANT/REVOKE USAGE should succeed without creating an empty mysql.db row.
	tk.MustExec(`GRANT USAGE ON usage_db.* TO 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT DB FROM mysql.db WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())
	tk.MustExec(`REVOKE USAGE ON usage_db.* FROM 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT DB FROM mysql.db WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())

	// Table- and column-scoped GRANT/REVOKE USAGE should succeed without creating empty privilege rows.
	tk.MustExec(`GRANT USAGE ON usage_db.t1 TO 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())
	tk.MustExec(`REVOKE USAGE ON usage_db.t1 FROM 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())

	tk.MustExec(`GRANT USAGE (c1) ON usage_db.t1 TO 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT Column_name FROM mysql.columns_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())
	tk.MustExec(`REVOKE USAGE (c1) ON usage_db.t1 FROM 'u_usage'@'localhost'`)
	tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT Column_name FROM mysql.columns_priv WHERE User='u_usage' AND Host='localhost'`).Check(testkit.Rows())

	// Column-scoped REVOKE USAGE still validates target table and column existence.
	err := tk.ExecToErr(`REVOKE USAGE (c_missing) ON usage_db.t1 FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "Unknown column: c_missing")
	err = tk.ExecToErr(`REVOKE USAGE (c1) ON usage_db.missing_tbl FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "Table 'usage_db.missing_tbl' doesn't exist")

	// Revoking actual privileges (or mixed USAGE + actual privileges / GRANT OPTION) without an existing row must still fail.
	err = tk.ExecToErr(`REVOKE SELECT ON usage_db.* FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on database usage_db")
	err = tk.ExecToErr(`REVOKE SELECT ON usage_db.t1 FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on table usage_db.t1")
	err = tk.ExecToErr(`REVOKE USAGE, SELECT ON usage_db.* FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on database usage_db")
	err = tk.ExecToErr(`REVOKE USAGE, SELECT ON usage_db.t1 FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on table usage_db.t1")
	err = tk.ExecToErr(`REVOKE GRANT OPTION ON usage_db.* FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on database usage_db")
	err = tk.ExecToErr(`REVOKE USAGE, GRANT OPTION ON usage_db.* FROM 'u_usage'@'localhost'`)
	require.ErrorContains(t, err, "There is no such grant defined for user 'u_usage' on host 'localhost' on database usage_db")

	// Scoped GRANT/REVOKE USAGE must not shadow or disturb wildcard database privileges.
	tk.MustExec(`CREATE DATABASE IF NOT EXISTS app_1`)
	tk.MustExec(`CREATE TABLE app_1.t1 (id int)`)
	tk.MustExec(`INSERT INTO app_1.t1 VALUES (42)`)
	tk.MustExec(`CREATE USER 'u_wild'@'localhost'`)
	tk.MustExec("GRANT SELECT ON `app_%`.* TO 'u_wild'@'localhost'")
	tk.MustExec(`GRANT USAGE ON app_1.* TO 'u_wild'@'localhost'`)
	tk.MustExec(`REVOKE USAGE ON app_1.* FROM 'u_wild'@'localhost'`)
	tk.MustQuery(`SELECT DB, Select_priv FROM mysql.db WHERE User='u_wild' AND Host='localhost' ORDER BY DB`).
		Check(testkit.Rows("app_% Y"))

	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "u_wild", Hostname: "localhost"}, nil, nil, nil))
	tkUser.MustQuery(`SELECT id FROM app_1.t1`).Check(testkit.Rows("42"))
}
