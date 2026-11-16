// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package commontest

import (
	"database/sql"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/server/tests/servertestkit"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// TestHandshakeDefaultDBWithTableLevelGrant pins Gitea #2802: the handshake
// default database must use the same visibility rule as `USE`, so a
// table-level grant satisfies the connection's `dbname`, while a database the
// account cannot see is rejected with 1044 (never a backend-unavailable 1105).
func TestHandshakeDefaultDBWithTableLevelGrant(t *testing.T) {
	ts := servertestkit.CreateTidbTestSuite(t)

	root, err := sql.Open("mysql", ts.GetDSN(func(c *mysql.Config) {
		c.DBName = ""
	}))
	require.NoError(t, err)
	defer func() { require.NoError(t, root.Close()) }()
	rootKit := testkit.NewDBTestKit(t, root)
	for _, stmt := range []string{
		"DROP DATABASE IF EXISTS handshake_tab",
		"DROP DATABASE IF EXISTS handshake_hidden",
		"CREATE DATABASE handshake_tab",
		"CREATE DATABASE handshake_hidden",
		"CREATE TABLE handshake_tab.granted (id INT PRIMARY KEY, v INT)",
		"CREATE TABLE handshake_tab.ungranted (id INT PRIMARY KEY, v INT)",
		"INSERT INTO handshake_tab.granted VALUES (1, 10)",
		"DROP USER IF EXISTS 'hs_tab'@'%'",
		"CREATE USER 'hs_tab'@'%' IDENTIFIED WITH mysql_native_password BY 'Hs-secret-1'",
		"GRANT SELECT ON handshake_tab.granted TO 'hs_tab'@'%'",
	} {
		rootKit.MustExec(stmt)
	}

	// MySQL 8: a table-level grant makes the database usable as the default
	// database of a connection.
	user, err := sql.Open("mysql", ts.GetDSN(func(c *mysql.Config) {
		c.User = "hs_tab"
		c.Passwd = "Hs-secret-1"
		c.DBName = "handshake_tab"
	}))
	require.NoError(t, err)
	defer func() { require.NoError(t, user.Close()) }()
	require.NoError(t, user.Ping())
	require.Equal(t, "handshake_tab", queryString(t, user, "SELECT DATABASE()"))
	require.Equal(t, "10", queryString(t, user, "SELECT v FROM granted WHERE id = 1"))

	// The grant stays scoped to the one table.
	_, err = user.Exec("SELECT v FROM ungranted WHERE id = 1")
	requireMySQLCode(t, err, errno.ErrColumnaccessDenied)

	// `USE` and the handshake default database agree.
	_, err = user.Exec("USE handshake_tab")
	require.NoError(t, err)
	require.Equal(t, "handshake_tab", queryString(t, user, "SELECT DATABASE()"))

	// A database without any visible object still rejects the handshake with
	// the 1044 permission error.
	hidden, err := sql.Open("mysql", ts.GetDSN(func(c *mysql.Config) {
		c.User = "hs_tab"
		c.Passwd = "Hs-secret-1"
		c.DBName = "handshake_hidden"
	}))
	require.NoError(t, err)
	defer func() { _ = hidden.Close() }()
	requireMySQLCode(t, hidden.Ping(), errno.ErrDBaccessDenied)

	// The same denial through `USE`.
	_, err = user.Exec("USE handshake_hidden")
	requireMySQLCode(t, err, errno.ErrDBaccessDenied)
}

func queryString(t *testing.T, db *sql.DB, query string) string {
	t.Helper()
	var value string
	require.NoError(t, db.QueryRow(query).Scan(&value))
	return value
}

func requireMySQLCode(t *testing.T, err error, code uint16) {
	t.Helper()
	require.Error(t, err)
	var myErr *mysql.MySQLError
	require.ErrorAs(t, err, &myErr)
	require.EqualValues(t, code, myErr.Number, myErr.Message)
}
