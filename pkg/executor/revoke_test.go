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

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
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

	t.Run("all scopes", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec(`CREATE TABLE test.revoke_all (a INT)`)
		tk.MustExec(`CREATE USER 'revoke_all'@'localhost', 'revoke_all'@'%'`)
		tk.MustExec(`GRANT SELECT ON *.* TO 'revoke_all'@'localhost' WITH GRANT OPTION`)
		tk.MustExec(`GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'revoke_all'@'localhost'`)
		tk.MustExec(`GRANT INSERT ON test.* TO 'revoke_all'@'localhost'`)
		tk.MustExec(`GRANT SELECT ON test.revoke_all TO 'revoke_all'@'localhost' WITH GRANT OPTION`)
		tk.MustExec(`GRANT UPDATE(a) ON test.revoke_all TO 'revoke_all'@'localhost'`)
		tk.MustExec(`GRANT SELECT ON test.* TO 'revoke_all'@'%'`)

		tk.MustExec(`REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'revoke_all'@'localhost'`)
		tk.MustExec(`REVOKE ALL, GRANT OPTION ON *.* FROM 'revoke_all'@'%'`)
		tk.MustQuery(`SELECT Host FROM mysql.db WHERE User = 'revoke_all' ORDER BY Host`).Check(testkit.Rows("%"))
		tk.MustQuery(`SELECT Host FROM mysql.tables_priv WHERE User = 'revoke_all'`).Check(testkit.Rows())
		tk.MustQuery(`SELECT Host FROM mysql.columns_priv WHERE User = 'revoke_all'`).Check(testkit.Rows())
		tk.MustQuery(`SELECT Select_priv, Grant_priv FROM mysql.user WHERE User = 'revoke_all' AND Host = 'localhost'`).Check(testkit.Rows("N N"))
		tk.MustQuery(`SELECT Priv FROM mysql.global_grants WHERE User = 'revoke_all'`).Check(testkit.Rows())
	})

	for _, policy := range []struct {
		name string
		semv2.Config
		wantErr int
	}{
		{
			name: "restricted table",
			Config: semv2.Config{
				RestrictedTables: []semv2.TableRestriction{{Schema: "test", Name: "revoke_policy", Hidden: true}},
			},
			wantErr: errno.ErrPrivilegeCheckFail,
		},
		{
			name:    "restricted privilege",
			Config:  semv2.Config{RestrictedPrivileges: []string{"UPDATE"}},
			wantErr: errno.ErrSpecificAccessDenied,
		},
	} {
		t.Run(policy.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec(`CREATE TABLE IF NOT EXISTS test.revoke_policy (a INT)`)
			tk.MustExec(`CREATE USER 'revoke_actor'@'localhost', 'revoke_first'@'localhost', 'revoke_target'@'localhost'`)
			defer tk.MustExec(`DROP USER 'revoke_actor'@'localhost', 'revoke_first'@'localhost', 'revoke_target'@'localhost'`)
			tk.MustExec(`GRANT ALL ON *.* TO 'revoke_actor'@'localhost' WITH GRANT OPTION`)
			tk.MustExec(`GRANT SELECT ON *.* TO 'revoke_first'@'localhost', 'revoke_target'@'localhost' WITH GRANT OPTION`)
			tk.MustExec(`GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'revoke_first'@'localhost', 'revoke_target'@'localhost'`)
			tk.MustExec(`GRANT INSERT ON test.* TO 'revoke_first'@'localhost', 'revoke_target'@'localhost'`)
			tk.MustExec(`GRANT SELECT ON test.revoke_policy TO 'revoke_target'@'localhost' WITH GRANT OPTION`)
			tk.MustExec(`GRANT UPDATE(a) ON test.revoke_policy TO 'revoke_target'@'localhost'`)
			grantSnapshot := func() [][][]any {
				var snapshot [][][]any
				for _, table := range []string{"user", "global_grants", "db", "tables_priv", "columns_priv"} {
					rows := tk.MustQuery("SELECT * FROM mysql." + table + " WHERE User IN ('revoke_first', 'revoke_target')").Sort().Rows()
					require.NotEmpty(t, rows)
					snapshot = append(snapshot, rows)
				}
				return snapshot
			}
			before := grantSnapshot()
			actor := testkit.NewTestKit(t, store)
			require.NoError(t, actor.Session().Auth(&auth.UserIdentity{Username: "revoke_actor", Hostname: "localhost"}, nil, nil, nil))
			policy.TiDBVersion = "v0.0.0"
			require.NoError(t, semv2.EnableBy(&policy.Config))
			defer semv2.Disable()
			actor.MustGetErrCode(`REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'revoke_first'@'localhost', 'revoke_target'@'localhost'`, policy.wantErr)
			require.Equal(t, before, grantSnapshot())
		})
	}

	t.Run("account snapshot", func(t *testing.T) {
		revoker := testkit.NewTestKit(t, store)
		renamer := testkit.NewTestKit(t, store)
		revoker.MustExec(`CREATE TABLE test.revoke_snapshot (a INT)`)
		revoker.MustExec(`CREATE USER 'revoke_snapshot_first'@'localhost', 'revoke_snapshot_source'@'localhost'`)
		revoker.MustExec(`GRANT SELECT ON *.* TO 'revoke_snapshot_first'@'localhost'`)
		revoker.MustExec(`GRANT INSERT ON test.revoke_snapshot TO 'revoke_snapshot_first'@'localhost'`)

		renamed := false
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/beforeRevokeAccountLookup", func(name string) {
			if name == "revoke_snapshot_target" {
				renamer.MustExec(`RENAME USER 'revoke_snapshot_source'@'localhost' TO 'revoke_snapshot_target'@'localhost'`)
				renamed = true
			}
		})
		revoker.MustContainErrMsg(`REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'revoke_snapshot_first'@'localhost', 'revoke_snapshot_target'@'localhost'`, "Unknown user: revoke_snapshot_target")
		require.True(t, renamed)
		revoker.MustQuery(`SELECT Select_priv FROM mysql.user WHERE User = 'revoke_snapshot_first'`).Check(testkit.Rows("Y"))
		revoker.MustQuery(`SELECT Table_priv FROM mysql.tables_priv WHERE User = 'revoke_snapshot_first'`).Check(testkit.Rows("Insert"))
	})

	t.Run("empty object grant", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec(`CREATE TABLE test.revoke_empty (a INT)`)
		tk.MustExec(`CREATE TABLE test.revoke_visible (a INT)`)
		tk.MustExec(`CREATE USER 'revoke_empty_actor'@'localhost', 'revoke_empty_target'@'localhost'`)
		tk.MustExec(`GRANT ALL ON *.* TO 'revoke_empty_actor'@'localhost' WITH GRANT OPTION`)
		tk.MustExec(`GRANT SELECT (a) ON test.revoke_empty TO 'revoke_empty_target'@'localhost'`)
		tk.MustExec(`REVOKE SELECT (a) ON test.revoke_empty FROM 'revoke_empty_target'@'localhost'`)
		tk.MustExec(`GRANT SELECT ON test.revoke_visible TO 'revoke_empty_target'@'localhost'`)
		tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User = 'revoke_empty_target' AND Table_priv = ''`).Check(testkit.Rows("revoke_empty"))
		tk.MustQuery(`SELECT Column_name FROM mysql.columns_priv WHERE User = 'revoke_empty_target'`).Check(testkit.Rows())

		actor := testkit.NewTestKit(t, store)
		require.NoError(t, actor.Session().Auth(&auth.UserIdentity{Username: "revoke_empty_actor", Hostname: "localhost"}, nil, nil, nil))
		require.NoError(t, semv2.EnableBy(&semv2.Config{
			TiDBVersion:      "v0.0.0",
			RestrictedTables: []semv2.TableRestriction{{Schema: "test", Name: "revoke_empty", Hidden: true}},
		}))
		defer semv2.Disable()
		actor.MustExec(`REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'revoke_empty_target'@'localhost'`)
		tk.MustQuery(`SELECT Table_name FROM mysql.tables_priv WHERE User = 'revoke_empty_target'`).Check(testkit.Rows())
	})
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
