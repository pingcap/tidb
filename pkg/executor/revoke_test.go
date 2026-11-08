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

func TestRevokeColumnPriv(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE USER u1")
	tk.MustExec("CREATE TABLE t1 (c1 int, c2 int)")

	// grant column priv should add records to both mysql.columns_priv and mysql.tables_priv
	tk.MustExec("GRANT SELECT(c1) ON test.t1 TO u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows("Select"))
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.RowsWithSep("|", "|Select"))
	tk.MustExec("GRANT SELECT(c2) ON test.t1 TO u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows("Select", "Select"))
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.RowsWithSep("|", "|Select"))

	// revoke column privilege should remove records from both mysql.columns_priv and mysql.tables_priv
	tk.MustExec("REVOKE SELECT(c1) ON t1 FROM u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows("Select"))
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.RowsWithSep("|", "|Select"))
	tk.MustExec("REVOKE SELECT(c2) ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows())
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.Rows())

	// revoke table privilege should also remove corresponding records from mysql.columns_priv
	tk.MustExec("GRANT SELECT,SELECT(c1) ON test.t1 TO u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows("Select"))
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.Rows("Select Select"))
	tk.MustExec("REVOKE SELECT ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows())
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.Rows())

	// Grant a column privilege WITH GRANT OPTION applies to all privileges on this table and not to the columns mentioned only.
	tk.MustExec("GRANT UPDATE(c1) ON test.t1 TO u1 WITH GRANT OPTION")
	tk.MustExec("REVOKE UPDATE ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv ORDER BY table_name, column_name").
		Check(testkit.Rows())
	tk.MustQuery(`SELECT table_priv,column_priv FROM mysql.tables_priv ORDER BY table_name`).
		Check(testkit.RowsWithSep("|", "Grant|"))

	// Table-level and column-level privilege can exist together
	tk.MustExec("DROP USER u1")
	tk.MustExec("CREATE USER u1")
	tk.MustExec("GRANT select,update,insert,select (c1), update (c1),insert(c1), references(c1) on t1 to u1;")
	tk.Session().GetSessionVars().User = &auth.UserIdentity{Username: "root", Hostname: "localhost"}
	tk.MustQuery("show grants for u1").Check(testkit.Rows("GRANT USAGE ON *.* TO `u1`@`%`",
		"GRANT SELECT,INSERT,UPDATE ON `test`.`t1` TO `u1`@`%`",
		"GRANT SELECT(`c1`), INSERT(`c1`), UPDATE(`c1`), REFERENCES(`c1`) ON `test`.`t1` TO `u1`@`%`"))
	tk.MustQuery("select table_priv,column_priv from mysql.tables_priv where user='u1'").
		Check(testkit.RowsWithSep(" | ", "Select,Insert,Update | Select,Insert,Update,References"))

	// Note that column-level UPDATE will be revoked
	tk.MustExec("REVOKE select (c1), update on t1 from u1")
	tk.MustQuery("select table_priv,column_priv from mysql.tables_priv where user='u1'").
		Check(testkit.RowsWithSep(" | ", "Select,Insert | Insert,References"))
	tk.MustExec("REVOKE select,update,insert,insert (c1) on t1 from u1")
	tk.MustQuery("select table_priv,column_priv from mysql.tables_priv where user='u1'").
		Check(testkit.RowsWithSep(" | ", " | References"))

	// Note that column-level REFERENCES will be revoked
	tk.MustExec("REVOKE ALL on t1 from u1")
	tk.MustQuery("select table_priv,column_priv from mysql.tables_priv where user='u1'").
		Check(testkit.Rows())

	// REVOKE ALL on a subset of columns must preserve the remaining column grants.
	// mysql.columns_priv stores individual privilege names, so REVOKE ALL(c1) must
	// recompute the tables_priv summary from the surviving privileges instead of
	// matching the "ALL PRIVILEGES" pseudo-name, which never appears there.
	tk.MustExec("DROP USER u1")
	tk.MustExec("CREATE USER u1")
	tk.MustExec("GRANT SELECT(c1, c2) ON test.t1 TO u1")
	tk.MustExec("REVOKE ALL(c1) ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_name, column_priv FROM mysql.columns_priv WHERE user='u1' ORDER BY column_name").
		Check(testkit.RowsWithSep("|", "c2|Select"))
	tk.MustQuery("SELECT table_priv, column_priv FROM mysql.tables_priv WHERE user='u1'").
		Check(testkit.RowsWithSep("|", "|Select"))
	// The surviving c2 grant must still be revocable.
	tk.MustExec("REVOKE SELECT(c2) ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_priv FROM mysql.columns_priv WHERE user='u1'").Check(testkit.Rows())
	tk.MustQuery("SELECT table_priv, column_priv FROM mysql.tables_priv WHERE user='u1'").Check(testkit.Rows())

	// A table-level REVOKE also removes the column grants of dropped columns.
	tk.MustExec("CREATE TABLE test.t3 (a int, b int)")
	tk.MustExec("GRANT SELECT(a, b) ON test.t3 TO u1")
	tk.MustExec("ALTER TABLE test.t3 DROP COLUMN b")
	tk.MustExec("REVOKE SELECT ON test.t3 FROM u1")
	tk.MustQuery("SELECT column_name FROM mysql.columns_priv WHERE user='u1' AND table_name='t3'").Check(testkit.Rows())
	tk.MustQuery("SELECT table_priv, column_priv FROM mysql.tables_priv WHERE user='u1' AND table_name='t3'").Check(testkit.Rows())

	// Older versions left the column privilege summary in mysql.tables_priv
	// empty. Revoking one column must not delete the table entry while other
	// columns are still granted.
	tk.MustExec("GRANT SELECT(c1, c2) ON test.t1 TO u1")
	tk.MustExec("UPDATE mysql.tables_priv SET Column_priv = '' WHERE user='u1' AND table_name='t1'")
	tk.MustExec("FLUSH PRIVILEGES")
	tk.MustExec("REVOKE ALL(c1) ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_name, column_priv FROM mysql.columns_priv WHERE user='u1' AND table_name='t1'").
		Check(testkit.RowsWithSep("|", "c2|Select"))
	tk.MustQuery("SELECT COUNT(*) FROM mysql.tables_priv WHERE user='u1' AND table_name='t1'").Check(testkit.Rows("1"))
	tk.MustExec("REVOKE SELECT(c2) ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_name FROM mysql.columns_priv WHERE user='u1' AND table_name='t1'").Check(testkit.Rows())
	// A table-level REVOKE also removes old-format column grants.
	tk.MustExec("GRANT SELECT(c1) ON test.t1 TO u1")
	tk.MustExec("UPDATE mysql.tables_priv SET Column_priv = '' WHERE user='u1' AND table_name='t1'")
	tk.MustExec("FLUSH PRIVILEGES")
	tk.MustExec("REVOKE SELECT ON test.t1 FROM u1")
	tk.MustQuery("SELECT column_name FROM mysql.columns_priv WHERE user='u1' AND table_name='t1'").Check(testkit.Rows())
	tk.MustQuery("SELECT COUNT(*) FROM mysql.tables_priv WHERE user='u1' AND table_name='t1'").Check(testkit.Rows("0"))
}
