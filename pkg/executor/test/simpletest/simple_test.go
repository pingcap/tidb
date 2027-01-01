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

package simpletest

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/stretchr/testify/require"
	"go.opencensus.io/stats/view"
)

func TestStarterUsernamePolicyInSimpleExec(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}

	restoreConfig := config.RestoreFunc()
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		restoreConfig()
		require.NoError(t, deploymode.Set(originalMode))
	})

	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "SYSTEM"
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create user if not exists `SYSTEM.r1`@`%`")
	tk.MustExec("create user if not exists `SYSTEM.u1`@`%`")

	tk.MustContainErrMsg("create user u2@'%' identified by 'pwd'", "User name must start with `SYSTEM.`")
	tk.MustContainErrMsg("create role r2", "User name must start with `SYSTEM.`")
	tk.MustExec("create role `SYSTEM.r2`")
	tk.MustQuery("select User from mysql.user where User='SYSTEM.r2' and Host='%'").Check(testkit.Rows("SYSTEM.r2"))
	tk.MustContainErrMsg("rename user `SYSTEM.u1`@`%` to u2@'%'", "User name must start with `SYSTEM.`")

	tk.MustExec("grant r1 to u1")
	tk.MustQuery("select TO_USER from mysql.role_edges where FROM_USER='SYSTEM.r1' and TO_USER='SYSTEM.u1' and TO_HOST='%'").Check(testkit.Rows("SYSTEM.u1"))

	tk.MustExec("set default role r1 to u1")
	tk.MustQuery("select USER, DEFAULT_ROLE_USER from mysql.default_roles where USER='SYSTEM.u1' and DEFAULT_ROLE_USER='SYSTEM.r1'").Check(testkit.Rows("SYSTEM.u1 SYSTEM.r1"))

	tk.MustExec("set default role none to u1")
	tk.MustQuery("select USER from mysql.default_roles where USER='SYSTEM.u1'").Check(testkit.Rows())

	tk.MustExec("set default role all to u1")
	tk.MustQuery("select USER, DEFAULT_ROLE_USER from mysql.default_roles where USER='SYSTEM.u1' and DEFAULT_ROLE_USER='SYSTEM.r1'").Check(testkit.Rows("SYSTEM.u1 SYSTEM.r1"))

	tk.MustExec("revoke r1 from u1")
	tk.MustQuery("select TO_USER from mysql.role_edges where FROM_USER='SYSTEM.r1' and TO_USER='SYSTEM.u1' and TO_HOST='%'").Check(testkit.Rows())
	tk.MustQuery("select USER from mysql.default_roles where USER='SYSTEM.u1'").Check(testkit.Rows())

	tk.MustExec("alter user u1 identified by 'pwd2'")
	tk.MustQuery("select authentication_string from mysql.user where user='SYSTEM.u1' and host='%'").Check(testkit.Rows(auth.EncodePassword("pwd2")))

	tk.MustExec("create user if not exists `SYSTEM.keao.yang`@`%`")
	tk.MustExec("alter user `keao.yang`@`%` identified by 'pwd3'")
	tk.MustQuery("select authentication_string from mysql.user where user='SYSTEM.keao.yang' and host='%'").Check(testkit.Rows(auth.EncodePassword("pwd3")))

	tk.MustExec("create user if not exists `SYSTEM.admin`@`%`")
	tk.MustExec("grant create user on *.* to `SYSTEM.admin`@`%`")
	tk.MustExec("create user if not exists `SYSTEM.u_sys`@`%`")
	tk.MustExec("grant system_user on *.* to `SYSTEM.u_sys`@`%`")
	adminTk := testkit.NewTestKit(t, store)
	require.NoError(t, adminTk.Session().Auth(&auth.UserIdentity{Username: "SYSTEM.admin", Hostname: "localhost", AuthUsername: "SYSTEM.admin", AuthHostname: "%"}, nil, nil, nil))
	adminTk.MustContainErrMsg("alter user u_sys identified by 'pwd4'", "SYSTEM_USER or SUPER")
	tk.MustQuery("select authentication_string from mysql.user where user='SYSTEM.u_sys' and host='%'").Check(testkit.Rows(auth.EncodePassword("")))

	tk.MustExec("set sql_mode=''")
	tk.MustContainErrMsg("grant select on *.* to u_auto@'%'", "User name must start with `SYSTEM.`")
	tk.MustQuery("select User from mysql.user where User='u_auto' and Host='%'").Check(testkit.Rows())
	tk.MustExec("set sql_mode=default")
}

func TestUserWithSetNames(t *testing.T) {
	store, _ := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("set names gbk;")

	tk.MustExec("drop user if exists '\xd2\xbb'@'localhost';")
	tk.MustExec("create user '\xd2\xbb'@'localhost' IDENTIFIED BY '\xd2\xbb';")

	result := tk.MustQuery("SELECT authentication_string FROM mysql.User WHERE User='\xd2\xbb' and Host='localhost';")
	result.Check(testkit.Rows(auth.EncodePassword("一")))

	tk.MustExec("ALTER USER '\xd2\xbb'@'localhost' IDENTIFIED BY '\xd2\xbb\xd2\xbb';")
	result = tk.MustQuery("SELECT authentication_string FROM mysql.User WHERE User='\xd2\xbb' and Host='localhost';")
	result.Check(testkit.Rows(auth.EncodePassword("一一")))

	tk.MustExec("RENAME USER '\xd2\xbb'@'localhost' to '\xd2\xbb'")

	tk.MustExec("drop user '\xd2\xbb';")
}

func TestTransaction(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("begin")
	ctx := tk.Session()
	require.True(t, inTxn(ctx))
	tk.MustExec("commit")
	require.False(t, inTxn(ctx))
	tk.MustExec("begin")
	require.True(t, inTxn(ctx))
	tk.MustExec("rollback")
	require.False(t, inTxn(ctx))

	// Test that begin implicitly commits previous transaction.
	tk.MustExec("use test")
	tk.MustExec("create table txn (a int)")
	tk.MustExec("begin")
	tk.MustExec("insert txn values (1)")
	tk.MustExec("begin")
	tk.MustExec("rollback")
	tk.MustQuery("select * from txn").Check(testkit.Rows("1"))

	// Test that DDL implicitly commits previous transaction.
	tk.MustExec("begin")
	tk.MustExec("insert txn values (2)")
	tk.MustExec("create table txn2 (a int)")
	tk.MustExec("rollback")
	tk.MustQuery("select * from txn").Check(testkit.Rows("1", "2"))
}

func inTxn(ctx sessionctx.Context) bool {
	return ctx.GetSessionVars().InTxn()
}

func TestRole(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Make sure user test not in mysql.User.
	result := tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test" and Host="localhost"`)
	result.Check(nil)

	// Test for DROP ROLE.
	createRoleSQL := `CREATE ROLE 'test'@'localhost';`
	tk.MustExec(createRoleSQL)
	// Make sure user test in mysql.User.
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("")))
	// Insert relation into mysql.role_edges
	tk.MustExec("insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('localhost','test','%','root')")
	tk.MustExec("insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('localhost','test1','localhost','test1')")
	// Insert relation into mysql.default_roles
	tk.MustExec("insert into mysql.default_roles (HOST,USER,DEFAULT_ROLE_HOST,DEFAULT_ROLE_USER) values ('%','root','localhost','test')")
	tk.MustExec("insert into mysql.default_roles (HOST,USER,DEFAULT_ROLE_HOST,DEFAULT_ROLE_USER) values ('localhost','test','%','test1')")

	dropUserSQL := `DROP ROLE IF EXISTS 'test'@'localhost' ;`
	err := tk.ExecToErr(dropUserSQL)
	require.NoError(t, err)

	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test" and Host="localhost"`)
	result.Check(nil)
	result = tk.MustQuery(`SELECT * FROM mysql.role_edges WHERE TO_USER="test" and TO_HOST="localhost"`)
	result.Check(nil)
	result = tk.MustQuery(`SELECT * FROM mysql.role_edges WHERE FROM_USER="test" and FROM_HOST="localhost"`)
	result.Check(nil)
	result = tk.MustQuery(`SELECT * FROM mysql.default_roles WHERE USER="test" and HOST="localhost"`)
	result.Check(nil)
	result = tk.MustQuery(`SELECT * FROM mysql.default_roles WHERE DEFAULT_ROLE_USER="test" and DEFAULT_ROLE_HOST="localhost"`)
	result.Check(nil)

	// Test for GRANT ROLE
	createRoleSQL = `CREATE ROLE 'r_1'@'localhost', 'r_2'@'localhost', 'r_3'@'localhost';`
	tk.MustExec(createRoleSQL)
	grantRoleSQL := `GRANT 'r_1'@'localhost' TO 'r_2'@'localhost';`
	tk.MustExec(grantRoleSQL)
	result = tk.MustQuery(`SELECT TO_USER FROM mysql.role_edges WHERE FROM_USER="r_1" and FROM_HOST="localhost"`)
	result.Check(testkit.Rows("r_2"))

	grantRoleSQL = `GRANT 'r_1'@'localhost' TO 'r_3'@'localhost', 'r_4'@'localhost';`
	err = tk.ExecToErr(grantRoleSQL)
	require.Error(t, err)

	// Test grant role for current_user();
	sessionVars := tk.Session().GetSessionVars()
	originUser := sessionVars.User
	sessionVars.User = &auth.UserIdentity{Username: "root", Hostname: "localhost", AuthUsername: "root", AuthHostname: "%"}
	tk.MustExec("grant 'r_1'@'localhost' to current_user();")
	tk.MustExec("revoke 'r_1'@'localhost' from 'root'@'%';")
	sessionVars.User = originUser

	result = tk.MustQuery(`SELECT FROM_USER FROM mysql.role_edges WHERE TO_USER="r_3" and TO_HOST="localhost"`)
	result.Check(nil)

	dropRoleSQL := `DROP ROLE IF EXISTS 'r_1'@'localhost' ;`
	tk.MustExec(dropRoleSQL)
	dropRoleSQL = `DROP ROLE IF EXISTS 'r_2'@'localhost' ;`
	tk.MustExec(dropRoleSQL)
	dropRoleSQL = `DROP ROLE IF EXISTS 'r_3'@'localhost' ;`
	tk.MustExec(dropRoleSQL)

	// Test for revoke role
	createRoleSQL = `CREATE ROLE 'test'@'localhost', r_1, r_2;`
	tk.MustExec(createRoleSQL)
	tk.MustExec("insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('localhost','test','%','root')")
	tk.MustExec("insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('%','r_1','%','root')")
	tk.MustExec("insert into mysql.role_edges (FROM_HOST,FROM_USER,TO_HOST,TO_USER) values ('%','r_2','%','root')")
	tk.MustExec("flush privileges")
	tk.MustExec("SET DEFAULT ROLE r_1, r_2 TO root")
	err = tk.ExecToErr("revoke test@localhost, r_1 from root;")
	require.NoError(t, err)
	err = tk.ExecToErr("revoke `r_2`@`%` from root, u_2;")
	require.Error(t, err)
	err = tk.ExecToErr("revoke `r_2`@`%` from root;")
	require.NoError(t, err)
	err = tk.ExecToErr("revoke `r_1`@`%` from root;")
	require.NoError(t, err)
	result = tk.MustQuery(`SELECT * FROM mysql.default_roles WHERE DEFAULT_ROLE_USER="test" and DEFAULT_ROLE_HOST="localhost"`)
	result.Check(nil)
	result = tk.MustQuery(`SELECT * FROM mysql.default_roles WHERE USER="root" and HOST="%"`)
	result.Check(nil)
	dropRoleSQL = `DROP ROLE 'test'@'localhost', r_1, r_2;`
	tk.MustExec(dropRoleSQL)

	ctx := tk.Session().(sessionctx.Context)
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "test1", Hostname: "localhost"}
	require.NotNil(t, tk.ExecToErr("SET ROLE role1, role2"))
	tk.MustExec("SET ROLE ALL")
	tk.MustExec("SET ROLE ALL EXCEPT role1, role2")
	tk.MustExec("SET ROLE DEFAULT")
	tk.MustExec("SET ROLE NONE")
}

func TestMaxUserConnections(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// test global variables max_user_connections.
	result := tk.MustQuery(`show variables like 'max_user_connections'`)
	result.Check(testkit.Rows("max_user_connections 0"))
	tk.MustExec(`set global max_user_connections = 3;`)
	tk.MustQuery(`show variables like 'max_user_connections'`).Check(testkit.Rows("max_user_connections 3"))
	// if the value < 0, set 0 to max_user_connections.
	tk.MustExec(`set global max_user_connections = -1;`)
	tk.MustQuery(`show variables like 'max_user_connections'`).Check(testkit.Rows("max_user_connections 0"))
	// if the value > 100000, set 100000 to max_user_connections.
	tk.MustExec(`set global max_user_connections = 100001;`)
	tk.MustQuery(`show variables like 'max_user_connections'`).Check(testkit.Rows("max_user_connections 100000"))
	tk.MustExec(`set global max_user_connections = 0;`)
	tk.MustQuery(`show variables like 'max_user_connections'`).Check(testkit.Rows("max_user_connections 0"))

	// create user with the default max_user_connections 0
	createUserSQL := `CREATE USER 'test'@'localhost';`
	tk.MustExec(createUserSQL)
	result = tk.MustQuery(`select user, max_user_connections from mysql.user`)
	result.Check(testkit.Rows("root 0", "test 0"))

	// create user with max_user_connections 3
	createUserSQL = `CREATE USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 3;`
	tk.MustExec(createUserSQL)
	result = tk.MustQuery(`select user, max_user_connections from mysql.user WHERE User="test1"`)
	result.Check(testkit.Rows("test1 3"))

	// test alter user with MAX_USER_CONNECTIONS
	alterUserSQL := `ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 4;`
	tk.MustExec(alterUserSQL)
	result = tk.MustQuery(`select user, max_user_connections from mysql.user WHERE User="test1"`)
	result.Check(testkit.Rows("test1 4"))
	alterUserSQL = `ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS -2;`
	_, err := tk.Exec(alterUserSQL)
	require.Error(t, err)
	require.Equal(t, err.Error(), "[parser:1064]You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 58 near \"-2;\" ")
	alterUserSQL = `ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 0;`
	tk.MustExec(alterUserSQL)
	result = tk.MustQuery(`select user, max_user_connections from mysql.user WHERE User="test1"`)
	result.Check(testkit.Rows("test1 0"))

	// grant the privilege of 'create user' to 'test1'@'localhost'
	tkTest1 := testkit.NewTestKit(t, store)
	require.NoError(t, tkTest1.Session().Auth(&auth.UserIdentity{Username: "test1", Hostname: "localhost"}, nil, nil, nil))
	_, err = tkTest1.Exec(`ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 2`)
	require.Error(t, err)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")
	tk.MustExec(`GRANT CREATE USER ON *.* TO 'test1'@'localhost'`)
	_, err = tkTest1.Exec(`ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 2`)
	require.Nil(t, err)

	// revert the privilege of 'create user' for 'test1'@'localhost'
	tk.MustExec(`REVOKE CREATE USER ON *.* FROM 'test1'@'localhost'`)
	_, err = tkTest1.Exec(`ALTER USER 'test1'@'localhost' WITH MAX_USER_CONNECTIONS 2`)
	require.Error(t, err)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")
}

func TestUser(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// Make sure user test not in mysql.User.
	result := tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test" and Host="localhost"`)
	result.Check(nil)
	// Create user test.
	createUserSQL := `CREATE USER 'test'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	// Make sure user test in mysql.User.
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("123")))
	// Create duplicate user with IfNotExists will be success.
	createUserSQL = `CREATE USER IF NOT EXISTS 'test'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)

	// Create duplicate user without IfNotExists will cause error.
	createUserSQL = `CREATE USER 'test'@'localhost' IDENTIFIED BY '123';`
	tk.MustGetErrCode(createUserSQL, mysql.ErrCannotUser)
	createUserSQL = `CREATE USER IF NOT EXISTS 'test'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Note|3163|User 'test'@'localhost' already exists."))
	dropUserSQL := `DROP USER IF EXISTS 'test'@'localhost' ;`
	tk.MustExec(dropUserSQL)
	// Create user test.
	createUserSQL = `CREATE USER 'test1'@'localhost';`
	tk.MustExec(createUserSQL)
	// Make sure user test in mysql.User.
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test1" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("")))
	dropUserSQL = `DROP USER IF EXISTS 'test1'@'localhost' ;`
	tk.MustExec(dropUserSQL)

	// Test create/alter user with `tidb_auth_token`
	tk.MustExec(`CREATE USER token_user IDENTIFIED WITH 'tidb_auth_token' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`SELECT plugin, token_issuer FROM mysql.user WHERE user = 'token_user'`).Check(testkit.Rows("tidb_auth_token issuer-abc"))
	tk.MustExec(`ALTER USER token_user REQUIRE token_issuer 'issuer-123'`)
	tk.MustQuery(`SELECT plugin, token_issuer FROM mysql.user WHERE user = 'token_user'`).Check(testkit.Rows("tidb_auth_token issuer-123"))
	tk.MustExec(`ALTER USER token_user IDENTIFIED WITH 'tidb_auth_token'`)
	tk.MustExec(`CREATE USER token_user1 IDENTIFIED WITH 'tidb_auth_token'`)
	tk.MustQuery(`show warnings`).Check(testkit.RowsWithSep("|", "Warning|1105|TOKEN_ISSUER is needed for 'tidb_auth_token' user, please use 'alter user' to declare it"))
	tk.MustExec(`CREATE USER temp_user IDENTIFIED WITH 'mysql_native_password' BY '1234' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`show warnings`).Check(testkit.RowsWithSep("|", "Warning|1105|TOKEN_ISSUER is not needed for 'mysql_native_password' user"))
	tk.MustExec(`ALTER USER temp_user IDENTIFIED WITH 'tidb_auth_token' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustExec(`ALTER USER temp_user IDENTIFIED WITH 'mysql_native_password' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`show warnings`).Check(testkit.RowsWithSep("|", "Warning|1105|TOKEN_ISSUER is not needed for the auth plugin"))
	tk.MustExec(`ALTER USER temp_user IDENTIFIED WITH 'tidb_auth_token'`)
	tk.MustQuery(`show warnings`).Check(testkit.RowsWithSep("|", "Warning|1105|Auth plugin 'tidb_auth_plugin' needs TOKEN_ISSUER"))
	tk.MustExec(`ALTER USER token_user REQUIRE SSL`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustExec(`ALTER USER token_user IDENTIFIED WITH 'mysql_native_password' BY '1234'`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustExec(`ALTER USER token_user IDENTIFIED WITH 'tidb_auth_token' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows())

	// Test alter user.
	createUserSQL = `CREATE USER 'test1'@'localhost' IDENTIFIED BY '123', 'test2'@'localhost' IDENTIFIED BY '123', 'test3'@'localhost' IDENTIFIED BY '123', 'test4'@'localhost' IDENTIFIED BY '123';`
	tk.MustExec(createUserSQL)
	alterUserSQL := `ALTER USER 'test1'@'localhost' IDENTIFIED BY '111';`
	tk.MustExec(alterUserSQL)
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test1" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("111")))
	alterUserSQL = `ALTER USER 'test_not_exist'@'localhost' IDENTIFIED BY '111';`
	tk.MustGetErrCode(alterUserSQL, mysql.ErrCannotUser)
	alterUserSQL = `ALTER USER 'test1'@'localhost' IDENTIFIED BY '222', 'test_not_exist'@'localhost' IDENTIFIED BY '111';`
	tk.MustGetErrCode(alterUserSQL, mysql.ErrCannotUser)
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test1" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("111")))
	alterUserSQL = `ALTER USER 'test4'@'localhost' IDENTIFIED WITH 'auth_socket';`
	tk.MustExec(alterUserSQL)
	result = tk.MustQuery(`SELECT plugin FROM mysql.User WHERE User="test4" and Host="localhost"`)
	result.Check(testkit.Rows("auth_socket"))

	alterUserSQL = `ALTER USER IF EXISTS 'test2'@'localhost' IDENTIFIED BY '222', 'test_not_exist'@'localhost' IDENTIFIED BY '1';`
	tk.MustExec(alterUserSQL)
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Note|3162|User 'test_not_exist'@'localhost' does not exist."))
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test2" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("222")))
	alterUserSQL = `ALTER USER IF EXISTS'test_not_exist'@'localhost' IDENTIFIED BY '1', 'test3'@'localhost' IDENTIFIED BY '333';`
	tk.MustExec(alterUserSQL)
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Note|3162|User 'test_not_exist'@'localhost' does not exist."))
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test3" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("333")))

	// Test alter user user().
	alterUserSQL = `ALTER USER USER() IDENTIFIED BY '1';`
	err := tk.ExecToErr(alterUserSQL)
	require.Truef(t, terror.ErrorEqual(err, errors.New("Session user is empty")), "err %v", err)
	sess, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tk.SetSession(sess)
	ctx := tk.Session().(sessionctx.Context)
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "test1", Hostname: "localhost", AuthUsername: "test1", AuthHostname: "localhost"}
	tk.MustExec(alterUserSQL)
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="test1" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("1")))

	tk.MustExec(`CREATE USER 'dpauth'@'localhost' IDENTIFIED BY 'authpw', 'dplogin'@'localhost' IDENTIFIED BY 'loginpw';`)
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "dplogin", Hostname: "localhost", AuthUsername: "dpauth", AuthHostname: "localhost"}
	tk.MustExec(`ALTER USER USER() IDENTIFIED BY 'newauthpw';`)
	tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="dpauth" and Host="localhost"`).
		Check(testkit.Rows(auth.EncodePassword("newauthpw")))
	tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="dplogin" and Host="localhost"`).
		Check(testkit.Rows(auth.EncodePassword("loginpw")))

	dropUserSQL = `DROP USER 'test1'@'localhost', 'test2'@'localhost', 'test3'@'localhost';`
	tk.MustExec(dropUserSQL)

	// Test drop user if exists.
	createUserSQL = `CREATE USER 'test1'@'localhost', 'test3'@'localhost';`
	tk.MustExec(createUserSQL)
	dropUserSQL = `DROP USER IF EXISTS 'test1'@'localhost', 'test2'@'localhost', 'test3'@'localhost' ;`
	tk.MustExec(dropUserSQL)
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Note|3162|User test2@localhost does not exist."))

	// Test negative cases without IF EXISTS.
	createUserSQL = `CREATE USER 'test1'@'localhost', 'test3'@'localhost';`
	tk.MustExec(createUserSQL)
	dropUserSQL = `DROP USER 'test1'@'localhost', 'test2'@'localhost', 'test3'@'localhost';`
	tk.MustGetErrCode(dropUserSQL, mysql.ErrCannotUser)
	dropUserSQL = `DROP USER 'test3'@'localhost';`
	tk.MustExec(dropUserSQL)
	dropUserSQL = `DROP USER 'test1'@'localhost';`
	tk.MustExec(dropUserSQL)
	// Test positive cases without IF EXISTS.
	createUserSQL = `CREATE USER 'test1'@'localhost', 'test3'@'localhost';`
	tk.MustExec(createUserSQL)
	dropUserSQL = `DROP USER 'test1'@'localhost', 'test3'@'localhost';`
	tk.MustExec(dropUserSQL)

	// Test 'identified by password'
	createUserSQL = `CREATE USER 'test1'@'localhost' identified by password 'xxx';`
	err = tk.ExecToErr(createUserSQL)
	require.Truef(t, terror.ErrorEqual(exeerrors.ErrPasswordFormat, err), "err %v", err)
	createUserSQL = `CREATE USER 'test1'@'localhost' identified by password '*3D56A309CD04FA2EEF181462E59011F075C89548';`
	tk.MustExec(createUserSQL)
	dropUserSQL = `DROP USER 'test1'@'localhost';`
	tk.MustExec(dropUserSQL)

	// Test drop user meet error
	err = tk.ExecToErr(dropUserSQL)
	require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrCannotUser.GenWithStackByArgs("DROP USER", "")), "err %v", err)

	createUserSQL = `CREATE USER 'test1'@'localhost'`
	tk.MustExec(createUserSQL)
	createUserSQL = `CREATE USER 'test2'@'localhost'`
	tk.MustExec(createUserSQL)

	dropUserSQL = `DROP USER 'test1'@'localhost', 'test2'@'localhost', 'test3'@'localhost';`
	err = tk.ExecToErr(dropUserSQL)
	require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrCannotUser.GenWithStackByArgs("DROP USER", "")), "err %v", err)

	// Close issue #17639
	dropUserSQL = `DROP USER if exists test3@'%'`
	tk.MustExec(dropUserSQL)
	createUserSQL = `create user test3@'%' IDENTIFIED WITH 'mysql_native_password' AS '*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9';`
	tk.MustExec(createUserSQL)
	querySQL := `select authentication_string from mysql.user where user="test3" ;`
	tk.MustQuery(querySQL).Check(testkit.Rows("*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9"))
	alterUserSQL = `alter user test3@'%' IDENTIFIED WITH 'mysql_native_password' AS '*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9';`
	tk.MustExec(alterUserSQL)
	tk.MustQuery(querySQL).Check(testkit.Rows("*6BB4837EB74329105EE4568DDA7DC67ED2CA2AD9"))

	createUserSQL = `create user userA@LOCALHOST;`
	tk.MustExec(createUserSQL)
	querySQL = `select user,host from mysql.user where user = 'userA';`
	tk.MustQuery(querySQL).Check(testkit.Rows("userA localhost"))

	createUserSQL = `create user userB@DEMO.com;`
	tk.MustExec(createUserSQL)
	querySQL = `select user,host from mysql.user where user = 'userB';`
	tk.MustQuery(querySQL).Check(testkit.Rows("userB demo.com"))

	createUserSQL = `create user userC@localhost;`
	tk.MustExec(createUserSQL)
	renameUserSQL := `rename user 'userC'@'localhost' to 'userD'@'Demo.com';`
	tk.MustExec(renameUserSQL)
	querySQL = `select user,host from mysql.user where user = 'userD';`
	tk.MustQuery(querySQL).Check(testkit.Rows("userD demo.com"))

	createUserSQL = `create user foo@localhost identified with 'foobar';`
	err = tk.ExecToErr(createUserSQL)
	require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrPluginIsNotLoaded), "err %v", err)

	tk.MustExec(`create user joan;`)
	tk.MustExec(`create user sally;`)
	tk.MustExec(`create role engineering;`)
	tk.MustExec(`create role consultants;`)
	tk.MustExec(`create role qa;`)
	tk.MustExec(`grant engineering to joan;`)
	tk.MustExec(`grant engineering to sally;`)
	tk.MustExec(`grant engineering, consultants to joan, sally;`)
	tk.MustExec(`grant qa to consultants;`)
	tk.MustExec("CREATE ROLE `engineering`@`US`;")
	tk.MustExec("create role `engineering`@`INDIA`;")
	tk.MustExec("grant `engineering`@`US` TO `engineering`@`INDIA`;")

	tk.MustQuery("select user,host from mysql.user where user='engineering' and host = 'india'").
		Check(testkit.Rows("engineering india"))
	tk.MustQuery("select user,host from mysql.user where user='engineering' and host = 'us'").
		Check(testkit.Rows("engineering us"))

	tk.MustExec("drop role engineering@INDIA;")
	tk.MustExec("drop role engineering@US;")

	tk.MustQuery("select user from mysql.user where user='engineering' and host = 'india'").Check(testkit.Rows())
	tk.MustQuery("select user from mysql.user where user='engineering' and host = 'us'").Check(testkit.Rows())
}

func TestAlterUserPreservesRequire(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec(`CREATE USER 'require_user'@'%' REQUIRE SUBJECT '/C=US/O=Example/CN=TiDB' SAN 'DNS:foo'`)
	priv := `{"ssl_type":3,"x509_subject":"/C=US/O=Example/CN=TiDB","san":"DNS:foo"}`
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(priv))

	// ALTER USER without a REQUIRE clause must not wipe the TLS requirements.
	tk.MustExec(`ALTER USER 'require_user'@'%' ACCOUNT LOCK`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(priv))
	tk.MustQuery(`SELECT Account_locked FROM mysql.user WHERE User='require_user' AND Host='%'`).Check(testkit.Rows("Y"))
	tk.MustQuery(`SHOW CREATE USER 'require_user'@'%'`).Check(testkit.Rows(
		"CREATE USER `require_user`@`%` IDENTIFIED WITH 'mysql_native_password' AS '' REQUIRE SUBJECT '/C=US/O=Example/CN=TiDB' SAN 'DNS:foo' PASSWORD EXPIRE DEFAULT ACCOUNT LOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"))

	// A few more attribute-only ALTERs must also preserve the requirements.
	tk.MustExec(`ALTER USER 'require_user'@'%' ACCOUNT UNLOCK`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(priv))
	tk.MustExec(`ALTER USER 'require_user'@'%' PASSWORD EXPIRE`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(priv))
	tk.MustExec(`ALTER USER 'require_user'@'%' COMMENT ''`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(priv))

	// An explicit REQUIRE clause is still honored.
	tk.MustExec(`ALTER USER 'require_user'@'%' REQUIRE SSL`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(`{"ssl_type":1}`))
	// REQUIRE NONE explicitly clears the requirements.
	tk.MustExec(`ALTER USER 'require_user'@'%' REQUIRE NONE`)
	tk.MustQuery(`SELECT Priv FROM mysql.global_priv WHERE User='require_user' AND Host='%'`).Check(testkit.Rows(`{}`))

	// A token-issuer-only REQUIRE is stored in mysql.user, not global_priv, so it
	// must not write an (empty) global_priv row.
	tk.MustExec(`CREATE USER 'token_only'@'%' IDENTIFIED WITH 'tidb_auth_token' REQUIRE token_issuer 'issuer-abc'`)
	tk.MustQuery(`SELECT count(*) FROM mysql.global_priv WHERE User='token_only' AND Host='%'`).Check(testkit.Rows("0"))
	tk.MustExec(`ALTER USER 'token_only'@'%' ACCOUNT LOCK`)
	tk.MustQuery(`SELECT count(*) FROM mysql.global_priv WHERE User='token_only' AND Host='%'`).Check(testkit.Rows("0"))
	tk.MustQuery(`SHOW CREATE USER 'token_only'@'%'`).Check(testkit.Rows(
		"CREATE USER `token_only`@`%` IDENTIFIED WITH 'tidb_auth_token' AS '' REQUIRE NONE token_issuer issuer-abc PASSWORD EXPIRE DEFAULT ACCOUNT LOCK PASSWORD HISTORY DEFAULT PASSWORD REUSE INTERVAL DEFAULT"))
}

func TestSetPwd(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	createUserSQL := `CREATE USER 'testpwd'@'localhost' IDENTIFIED BY '';`
	tk.MustExec(createUserSQL)
	result := tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="testpwd" and Host="localhost"`)
	result.Check(testkit.Rows(""))

	// set password for
	tk.MustExec(`SET PASSWORD FOR 'testpwd'@'localhost' = 'password';`)
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="testpwd" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("password")))

	tk.MustExec(`CREATE USER 'testpwdsock'@'localhost' IDENTIFIED WITH 'auth_socket';`)
	tk.MustExec(`SET PASSWORD FOR 'testpwdsock'@'localhost' = 'password';`)
	result = tk.MustQuery("show warnings")
	result.Check(testkit.Rows("Note 1699 SET PASSWORD has no significance for user 'testpwdsock'@'localhost' as authentication plugin does not support it."))

	// set password
	setPwdSQL := `SET PASSWORD = 'pwd'`
	// Session user is empty.
	err := tk.ExecToErr(setPwdSQL)
	require.Error(t, err)
	sess, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	tk.SetSession(sess)
	ctx := tk.Session().(sessionctx.Context)
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "testpwd1", Hostname: "localhost", AuthUsername: "testpwd1", AuthHostname: "localhost"}
	// Session user doesn't exist.
	err = tk.ExecToErr(setPwdSQL)
	require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrPasswordNoMatch), "err %v", err)
	// normal
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "testpwd", Hostname: "localhost", AuthUsername: "testpwd", AuthHostname: "localhost"}
	tk.MustExec(setPwdSQL)
	result = tk.MustQuery(`SELECT authentication_string FROM mysql.User WHERE User="testpwd" and Host="localhost"`)
	result.Check(testkit.Rows(auth.EncodePassword("pwd")))

	// Test running SET PASSWORD FOR without sufficient privileges.
	// Create user u1 with super privilege.
	tk.MustExec("create user 'u1'")
	tk.MustExec("grant super on *.* to u1")
	// Create user u2 with create user privilege.
	tk.MustExec("create user 'u2'")
	tk.MustExec("grant create user on *.* to u2")

	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "u2", Hostname: "localhost"}, nil, nil, nil))
	// Should have the correct error message saying u2 does not have enough privileges.
	tk2.MustContainErrMsg("set password for 'u1'='randompassword'", "[executor:1044]Access denied for user 'u2'")
}

func TestFlushPrivilegesPanic(t *testing.T) {
	defer view.Stop()
	// Run in a separate suite because this test need to set SkipGrantTable config.
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() {
		err := store.Close()
		require.NoError(t, err)
	}()

	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SkipGrantTable = true
	})

	dom, err := session.BootstrapSession(store)
	require.NoError(t, err)
	defer dom.Close()

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("FLUSH PRIVILEGES")
}

func TestDropPartitionStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	// Use the testSerialSuite to fix the unstable test
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`create database if not exists test_drop_gstats`)
	tk.MustExec("use test_drop_gstats")
	tk.MustExec("drop table if exists test_drop_gstats;")
	tk.MustExec(`create table test_drop_gstats (
	a int,
	key(a)
)
partition by range (a) (
	partition p0 values less than (10),
	partition p1 values less than (20),
	partition global values less than (30)
)`)
	tk.MustExec("set @@tidb_analyze_version = 2")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("insert into test_drop_gstats values (1), (5), (11), (15), (21), (25)")
	tk.MustExec("flush stats_delta *.*")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test_drop_gstats"), ast.NewCIStr("test_drop_gstats"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	globalID := tblInfo.ID
	p0ID := tblInfo.Partition.Definitions[0].ID
	p1ID := tblInfo.Partition.Definitions[1].ID
	globalpID := tblInfo.Partition.Definitions[2].ID

	checkPartitionStats := func(existingOnes ...int64) {
		strs := make([]string, 0, len(existingOnes))
		for _, id := range existingOnes {
			strs = append(strs, strconv.FormatInt(id, 10))
		}
		tk.MustQuery("select table_id from mysql.stats_histograms where stats_ver > 0 group by table_id order by table_id").Check(testkit.Rows(strs...))
	}

	tk.MustExec("analyze table test_drop_gstats")
	checkPartitionStats(globalID, p0ID, p1ID, globalpID)

	tk.MustExec("drop stats test_drop_gstats partition p0")
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1681|'DROP STATS ... PARTITION ...' is deprecated and will be removed in a future release."))
	checkPartitionStats(globalID, p1ID, globalpID)

	err = tk.ExecToErr("drop stats test_drop_gstats partition abcde")
	require.Error(t, err)
	require.Equal(t, "can not found the specified partition name abcde in the table definition", err.Error())

	tk.MustExec("drop stats test_drop_gstats partition global")
	checkPartitionStats(globalID, p1ID)

	tk.MustExec("drop stats test_drop_gstats global")
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1287|'DROP STATS ... GLOBAL' is deprecated and will be removed in a future release. Please use DROP STATS ... instead"))
	checkPartitionStats(p1ID)

	tk.MustExec("analyze table test_drop_gstats")
	checkPartitionStats(globalID, p0ID, p1ID, globalpID)

	tk.MustExec("drop stats test_drop_gstats partition p0, p1, global")
	checkPartitionStats(globalID)

	tk.MustExec("analyze table test_drop_gstats")
	checkPartitionStats(globalID, p0ID, p1ID, globalpID)

	tk.MustExec("drop stats test_drop_gstats")
	checkPartitionStats()
}

func TestDropStats(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t (c1 int, c2 int, index idx(c1, c2))")
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableInfo := tbl.Meta()
	h := dom.StatsHandle()
	h.ClearForTest()
	testKit.MustExec("analyze table t")
	statsTbl := h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl.Pseudo)
	require.Equal(t, statsTbl.StatsVer, statistics.Version2)

	testKit.MustExec("drop stats t")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	statsTbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl.Pseudo)
	require.Equal(t, statsTbl.StatsVer, statistics.Version0)
	statsTbl.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})
	statsTbl.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
		require.Equal(t, int(idx.StatsVer), statistics.Version0)
		require.False(t, idx.IsStatsInitialized())
		return false
	})

	testKit.MustExec("analyze table t")
	statsTbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl.Pseudo)

	h.SetLeaseForTest(1)
	testKit.MustExec("drop stats t")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	statsTbl = h.GetPhysicalTableStats(tableInfo.ID, tableInfo)
	require.False(t, statsTbl.Pseudo)
	require.Equal(t, statsTbl.StatsVer, statistics.Version0)
	statsTbl.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})
	statsTbl.ForEachIndexImmutable(func(_ int64, idx *statistics.Index) bool {
		require.Equal(t, int(idx.StatsVer), statistics.Version0)
		require.False(t, idx.IsStatsInitialized())
		return false
	})
	h.SetLeaseForTest(0)
}

func TestDropStatsForMultipleTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testKit := testkit.NewTestKit(t, store)
	testKit.MustExec("use test")
	testKit.MustExec("create table t1 (c1 int, c2 int, index idx(c1, c2))")
	testKit.MustExec("create table t2 (c1 int, c2 int, index idx(c1, c2))")

	is := dom.InfoSchema()
	tbl1, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
	require.NoError(t, err)
	tableInfo1 := tbl1.Meta()

	tbl2, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t2"))
	require.NoError(t, err)
	tableInfo2 := tbl2.Meta()

	h := dom.StatsHandle()
	h.ClearForTest()
	testKit.MustExec("analyze table t1, t2")
	statsTbl1 := h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.False(t, statsTbl1.Pseudo)
	require.Equal(t, statsTbl1.StatsVer, statistics.Version2)
	statsTbl2 := h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Equal(t, statsTbl2.StatsVer, statistics.Version2)

	testKit.MustExec("drop stats t1, t2")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	statsTbl1 = h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.False(t, statsTbl1.Pseudo)
	require.Equal(t, statsTbl1.StatsVer, statistics.Version0)
	statsTbl1.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Equal(t, statsTbl2.StatsVer, statistics.Version0)
	statsTbl2.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})

	testKit.MustExec("analyze table t1, t2")
	statsTbl1 = h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.False(t, statsTbl1.Pseudo)
	require.Equal(t, statsTbl1.StatsVer, statistics.Version2)
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Equal(t, statsTbl2.StatsVer, statistics.Version2)

	h.SetLeaseForTest(1)
	testKit.MustExec("drop stats t1, t2")
	require.Nil(t, h.Cache().Update(context.Background(), is))
	statsTbl1 = h.GetPhysicalTableStats(tableInfo1.ID, tableInfo1)
	require.False(t, statsTbl1.Pseudo)
	require.Equal(t, statsTbl1.StatsVer, statistics.Version0)
	statsTbl1.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})
	statsTbl2 = h.GetPhysicalTableStats(tableInfo2.ID, tableInfo2)
	require.False(t, statsTbl2.Pseudo)
	require.Equal(t, statsTbl2.StatsVer, statistics.Version0)
	statsTbl2.ForEachColumnImmutable(func(_ int64, col *statistics.Column) bool {
		require.Equal(t, int(col.StatsVer), statistics.Version0)
		require.False(t, col.StatsLoadedStatus.IsStatsInitialized())
		return false
	})
	h.SetLeaseForTest(0)
}

func TestKillStmt(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	sv := server.CreateMockServer(t, store)
	sv.SetDomain(dom)
	defer sv.Close()

	conn1 := server.CreateMockConn(t, sv)
	tk := testkit.NewTestKitWithSession(t, store, conn1.Context().Session)

	originCfg := config.GetGlobalConfig()
	newCfg := *originCfg
	newCfg.EnableGlobalKill = false
	config.StoreGlobalConfig(&newCfg)
	defer func() {
		config.StoreGlobalConfig(originCfg)
	}()

	connID := conn1.ID()

	tk.MustExec("use test")
	tk.MustExec(fmt.Sprintf("kill %d", connID))
	result := tk.MustQuery("show warnings")
	result.Check(testkit.Rows("Warning 1105 Invalid operation. Please use 'KILL TIDB [CONNECTION | QUERY] [connectionID | CONNECTION_ID()]' instead"))

	newCfg2 := *originCfg
	newCfg2.EnableGlobalKill = true
	config.StoreGlobalConfig(&newCfg2)

	// ZERO serverID, treated as truncated.
	tk.MustExec("kill 1")
	result = tk.MustQuery("show warnings")
	result.Check(testkit.Rows("Warning 1105 Kill failed: Received a 32bits truncated ConnectionID, expect 64bits. Please execute 'KILL [CONNECTION | QUERY] ConnectionID' to send a Kill without truncating ConnectionID."))

	// truncated
	tk.MustExec("kill 101")
	result = tk.MustQuery("show warnings")
	result.Check(testkit.Rows("Warning 1105 Kill failed: Received a 32bits truncated ConnectionID, expect 64bits. Please execute 'KILL [CONNECTION | QUERY] ConnectionID' to send a Kill without truncating ConnectionID."))

	// excceed int64
	tk.MustExec("kill 9223372036854775808") // 9223372036854775808 == 2^63
	result = tk.MustQuery("show warnings")
	result.Check(testkit.Rows("Warning 1105 Parse ConnectionID failed: unexpected connectionID exceeds int64"))

	// local kill
	connIDAllocator := globalconn.NewGlobalAllocator(dom.ServerID, false)
	killConnID := connIDAllocator.NextID()
	tk.MustExec("kill " + strconv.FormatUint(killConnID, 10))
	result = tk.MustQuery("show warnings")
	result.Check(testkit.Rows())

	tk.MustExecToErr("kill rand()", "Invalid operation. Please use 'KILL TIDB [CONNECTION | QUERY] [connectionID | CONNECTION_ID()]' instead")
	tk.MustGetErrCode("kill connection_id()", mysql.ErrQueryInterrupted)
	// remote kill is tested in `tests/globalkilltest`
}

func TestSelectWhereInvalidDSTTime(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int, ts timestamp)")
	tk.MustExec(`set time_zone = "UTC"`)
	tk.MustExec("insert into t values (1, '1970-01-01 00:00:01')")
	tk.MustExec("insert into t values (2, '2025-03-30 00:59:59')")
	tk.MustExec("insert into t values (3, '2025-03-30 01:00:00')")
	tk.MustExec(`set time_zone = "Europe/Amsterdam"`)
	tk.MustExec(`set sql_mode = ''`)
	// This will be adjusted to '2025-03-30 03:00:00+02:00'
	tk.MustExec("insert into t values (4, '2025-03-30 02:30:00')")
	tk.MustQuery(`show warnings`).Check(testkit.Rows("Warning 1292 Incorrect timestamp value: '2025-03-30 02:30:00' for column 'ts' at row 1"))
	tk.MustExec(`set sql_mode = DEFAULT`)
	tk.MustQuery(`select *, unix_timestamp(ts) from t`).Sort().Check(testkit.Rows(""+
		"1 1970-01-01 01:00:01 1",
		"2 2025-03-30 01:59:59 1743296399",
		"3 2025-03-30 03:00:00 1743296400",
		"4 2025-03-30 03:00:00 1743296400"))

	// Compares as DATETIME; every row is read and converted to DATETIME by current TIME_ZONE,
	// and compared with the range which is in DATETIME
	tk.MustQuery(`select *, unix_timestamp(ts) from t where ts between '2025-03-30 02:30:00' AND '2025-03-30 03:00:00'`).Check(testkit.Rows("3 2025-03-30 03:00:00 1743296400", "4 2025-03-30 03:00:00 1743296400"))
	tk.MustQuery(`show warnings`).Sort().Check(testkit.Rows("Warning 8179 Timestamp is not valid, since it is in Daylight Saving Time transition '{2025 3 30 2 30 0 0}' for time zone 'Europe/Amsterdam'"))
	explain := tk.MustQuery(`explain select *, unix_timestamp(ts) from t where ts between '2025-03-30 02:30:00' AND '2025-03-30 03:00:00'`)
	explain.MultiCheckContain([]string{"TableFullScan", "ge(test.t.ts, 2025-03-30 02:30:00.000000)", "le(test.t.ts, 2025-03-30 03:00:00.000000)"})

	// Compares as TIMESTAMP; the range is converted to TIMESTAMP by current TIME_ZONE,
	// and then compared with the row which is TIMESTAMP.
	tk.MustExec("alter table t add index idx_ts(ts)")
	tk.MustQuery(`select *, unix_timestamp(ts) from t where ts between '2025-03-30 02:30:00' AND '2025-03-30 03:00:00'`).Check(testkit.Rows("3 2025-03-30 03:00:00 1743296400", "4 2025-03-30 03:00:00 1743296400"))
	explain = tk.MustQuery(`explain select *, unix_timestamp(ts) from t where ts between '2025-03-30 02:30:00' AND '2025-03-30 03:00:00'`)
	explain.MultiCheckContain([]string{"IndexLookUp", "range:[2025-03-30 03:00:00,2025-03-30 03:00:00]"})
	explain.CheckNotContain("02:30:00")
	// Why 3 warnings?!?
	tk.MustQuery(`show warnings`).Check(testkit.Rows("Warning 8179 Timestamp is not valid, since it is in Daylight Saving Time transition '{2025 3 30 2 30 0 0}' for time zone 'Europe/Amsterdam'",
		"Warning 8179 Timestamp is not valid, since it is in Daylight Saving Time transition '{2025 3 30 2 30 0 0}' for time zone 'Europe/Amsterdam'",
		"Warning 8179 Timestamp is not valid, since it is in Daylight Saving Time transition '{2025 3 30 2 30 0 0}' for time zone 'Europe/Amsterdam'"))
}

func TestSignal(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	checkSignalError := func(sql string, code uint16, state, msg string) {
		err := tk.ExecToErr(sql)
		require.Error(t, err, sql)
		sigErr, ok := errors.Cause(err).(*mysql.SignalError)
		require.True(t, ok, "%s: %v", sql, err)
		require.Equal(t, code, sigErr.Code, sql)
		require.Equal(t, state, sigErr.State, sql)
		require.Equal(t, msg, sigErr.Message, sql)
	}

	// The error code depends on the SQLSTATE class, and the SQLSTATE is kept as it is.
	checkSignalError("signal sqlstate '45000'", mysql.ErrSignalException, "45000", "Unhandled user-defined exception condition")
	tk.MustQuery("show errors").Check(testkit.Rows("Error 1644 Unhandled user-defined exception condition"))
	checkSignalError("signal sqlstate value 'HY000'", mysql.ErrSignalException, "HY000", "Unhandled user-defined exception condition")
	checkSignalError("signal sqlstate '02000'", mysql.ErrSignalNotFound, "02000", "Unhandled user-defined not found condition")
	checkSignalError("signal sqlstate '45000' set mysql_errno = 1020, message_text = 'Snapshot conflict'", 1020, "45000", "Snapshot conflict")
	checkSignalError("signal sqlstate '45000' set message_text = 'a', mysql_errno = 65535", 65535, "45000", "a")
	checkSignalError("signal sqlstate '45000' set mysql_errno = 12.7", 13, "45000", "Unhandled user-defined exception condition")
	tk.MustExec("set @msg = 'from variable', @errno = 1234")
	checkSignalError("signal sqlstate '45000' set message_text = @msg, mysql_errno = @errno", 1234, "45000", "from variable")
	tk.MustExec("set @@session.time_zone = '+08:00'")
	checkSignalError("signal sqlstate '45000' set message_text = @@time_zone", mysql.ErrSignalException, "45000", "+08:00")

	// A truncated MYSQL_ERRNO value is a warning.
	checkSignalError("signal sqlstate '45000' set mysql_errno = '12abc'", 12, "45000", "Unhandled user-defined exception condition")
	tk.MustQuery("show warnings").CheckAt([]int{0, 1}, testkit.Rows("Warning 1292", "Error 12"))
	// Only the integer prefix of a string is used, so it is not rounded.
	checkSignalError("signal sqlstate '45000' set mysql_errno = '12.7'", 12, "45000", "Unhandled user-defined exception condition")
	tk.MustQuery("show warnings").CheckAt([]int{0, 1}, testkit.Rows("Warning 1292", "Error 12"))
	checkSignalError("signal sqlstate '45000' set mysql_errno = '1e3'", 1, "45000", "Unhandled user-defined exception condition")
	checkSignalError("signal sqlstate '45000' set mysql_errno = '65535.9'", 65535, "45000", "Unhandled user-defined exception condition")
	tk.MustExec("set @errno = '12.7'")
	checkSignalError("signal sqlstate '45000' set mysql_errno = @errno", 12, "45000", "Unhandled user-defined exception condition")
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = '0.9'", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of '0.9'")

	// The '01' class is a warning.
	tk.MustExec("signal sqlstate '01000'")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1642 Unhandled user-defined warning condition"))
	tk.MustExec("signal sqlstate '01234' set message_text = 'my warning', mysql_errno = 1000")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1000 my warning"))

	// Invalid values.
	tk.MustGetErrCode("signal sqlstate '00000'", mysql.ErrSpBadSQLstate)
	tk.MustGetErrCode("signal sqlstate '4500'", mysql.ErrSpBadSQLstate)
	tk.MustGetErrCode("signal sqlstate '45000' set message_text = 'a', message_text = 'b'", mysql.ErrDupSignalSet)
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = 0", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of '0'")
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = 65536", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of '65536'")
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = 'abc'", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of 'abc'")
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = null", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of 'NULL'")
	tk.MustGetErrMsg("signal sqlstate '45000' set message_text = @undefined", "[variable:1231]Variable 'MESSAGE_TEXT' can't be set to the value of 'NULL'")
	// MESSAGE_TEXT is checked before MYSQL_ERRNO.
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = 0, message_text = null", "[variable:1231]Variable 'MESSAGE_TEXT' can't be set to the value of 'NULL'")

	// MESSAGE_TEXT is limited to 128 characters.
	tk.MustExec("set @msg = repeat('é', 128)")
	checkSignalError("signal sqlstate '45000' set message_text = @msg", mysql.ErrSignalException, "45000", strings.Repeat("é", 128))
	tk.MustExec("set @msg = repeat('é', 129)")
	tk.MustGetErrMsg("signal sqlstate '45000' set message_text = @msg", "[executor:1648]Data too long for condition item 'MESSAGE_TEXT'")
	tk.MustExec("set sql_mode = ''")
	checkSignalError("signal sqlstate '45000' set message_text = @msg", mysql.ErrSignalException, "45000", strings.Repeat("é", 128))
	tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1647 Data truncated for condition item 'MESSAGE_TEXT'",
		"Error 1644 "+strings.Repeat("é", 128)))
	tk.MustExec("signal sqlstate '01000' set message_text = @msg")
	tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1647 Data truncated for condition item 'MESSAGE_TEXT'",
		"Warning 1642 "+strings.Repeat("é", 128)))
	tk.MustExec("set sql_mode = default")

	// The length of a binary string is counted in bytes.
	hexMsg := func(chars int) string { return "0x" + strings.Repeat("C3A9", chars) }
	checkSignalError("signal sqlstate '45000' set message_text = "+hexMsg(64), mysql.ErrSignalException, "45000", strings.Repeat("é", 64))
	checkSignalError("signal sqlstate '45000' set message_text = _utf8mb4 "+hexMsg(128), mysql.ErrSignalException, "45000", strings.Repeat("é", 128))
	tk.MustExec("set @msg = cast(repeat('é', 65) as binary)")
	for _, value := range []string{hexMsg(65), hexMsg(128), "_binary '" + strings.Repeat("é", 65) + "'", "@msg"} {
		tk.MustGetErrMsg("signal sqlstate '45000' set message_text = "+value, "[executor:1648]Data too long for condition item 'MESSAGE_TEXT'")
	}
	tk.MustExec("set sql_mode = ''")
	// MySQL reports the truncation, but keeps up to 128 utf8mb4 characters.
	checkSignalError("signal sqlstate '45000' set message_text = "+hexMsg(129), mysql.ErrSignalException, "45000", strings.Repeat("é", 128))
	checkSignalError("signal sqlstate '45000' set message_text = @msg", mysql.ErrSignalException, "45000", strings.Repeat("é", 65))
	tk.MustQuery("show warnings").Check(testkit.Rows(
		"Warning 1647 Data truncated for condition item 'MESSAGE_TEXT'",
		"Error 1644 "+strings.Repeat("é", 65)))
	tk.MustExec("set sql_mode = default")

	// TiDB keeps a latin1 string in UTF-8, so its length is not the number of bytes.
	tk.MustExec("set @msg = convert(repeat('é', 128) using latin1)")
	checkSignalError("signal sqlstate '45000' set message_text = @msg", mysql.ErrSignalException, "45000", strings.Repeat("é", 128))
	tk.MustExec("set @msg = convert(repeat('é', 129) using latin1)")
	tk.MustGetErrMsg("signal sqlstate '45000' set message_text = @msg", "[executor:1648]Data too long for condition item 'MESSAGE_TEXT'")

	// Unsupported forms return an error.
	tk.MustGetErrMsg("signal my_condition", "[executor:1319]Undefined CONDITION: my_condition")
	tk.MustGetErrMsg("signal ``", "[executor:1319]Undefined CONDITION: ")
	tk.MustGetErrMsg("signal sqlstate '45000' set class_origin = 'a'", "[planner:1235]This version of TiDB doesn't yet support 'SIGNAL with condition information item CLASS_ORIGIN'")
	tk.MustGetErrCode("prepare stmt from 'signal sqlstate ''45000'''", mysql.ErrUnsupportedPs)

	// The error does not end the transaction.
	tk.MustExec("create table t (id int primary key)")
	tk.MustExec("begin")
	tk.MustExec("insert into t values (1)")
	checkSignalError("signal sqlstate '40001' set mysql_errno = 1213, message_text = 'Deadlock found'", 1213, "40001", "Deadlock found")
	require.True(t, tk.Session().GetSessionVars().InTxn())
	tk.MustQuery("select * from t").Check(testkit.Rows("1"))
	tk.MustExec("rollback")
	tk.MustQuery("select * from t").Check(testkit.Rows())

	// Also not when other errors abort it, because uniqueness is checked late.
	tk.MustExec("set tidb_constraint_check_in_place_pessimistic = off, tidb_enable_select_for_share = off")
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into t values (1)")
	checkSignalError("signal sqlstate '45000' set message_text = 'late'", mysql.ErrSignalException, "45000", "late")
	require.True(t, tk.Session().GetSessionVars().InTxn())
	tk.MustGetErrMsg("signal sqlstate '45000' set mysql_errno = 0", "[variable:1231]Variable 'MYSQL_ERRNO' can't be set to the value of '0'")
	require.True(t, tk.Session().GetSessionVars().InTxn())
	tk.MustExec("commit")
	tk.MustQuery("select * from t").Check(testkit.Rows("1"))
}

func TestHashingPasswordFormatValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	validSalt := "01234567890123456789"
	validDigest := strings.Repeat("a", 43)
	validPayload := validSalt + validDigest
	validHashes := []string{
		"",
		"$A$001$" + validPayload,
		"$A$005$" + validPayload,
		"$A$00A$" + validPayload,
		"$A$FFF$" + validPayload,
	}
	invalidHashes := []string{
		strings.Repeat("0", 70),
		strings.Repeat("x", 58) + "$A$005$12345",
		"$B$005$" + validPayload,
		"$A$000$" + validPayload,
		"$A$-01$" + validPayload,
		"$A$+05$" + validPayload,
		"$A$05$" + validSalt + strings.Repeat("a", 44),
		"$A$0005$" + validSalt + strings.Repeat("a", 42),
		"$A$005$" + strings.Repeat("s", 10) + "$" + strings.Repeat("d", 52),
		"$A$005$short",
		"$A$005$" + validPayload + "x",
	}

	for _, plugin := range []string{mysql.AuthCachingSha2Password, mysql.AuthTiDBSM3Password} {
		user := fmt.Sprintf("hash_val_%s", plugin)
		for i, h := range validHashes {
			if i == 0 {
				tk.MustExec(fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED WITH '%s' AS '%s'", user, plugin, h))
			} else {
				tk.MustExec(fmt.Sprintf("ALTER USER '%s'@'%%' IDENTIFIED WITH '%s' AS '%s'", user, plugin, h))
			}
			tk.MustQuery(fmt.Sprintf("SELECT authentication_string FROM mysql.user WHERE user = '%s'", user)).Check(testkit.Rows(h))
		}

		// Reset to a known valid hash and ensure malformed hashes do not overwrite it.
		keepHash := "$A$005$" + validPayload
		tk.MustExec(fmt.Sprintf("ALTER USER '%s'@'%%' IDENTIFIED WITH '%s' AS '%s'", user, plugin, keepHash))
		for i, h := range invalidHashes {
			badUser := fmt.Sprintf("bad_%s_%d", plugin, i)
			err := tk.ExecToErr(fmt.Sprintf("CREATE USER '%s'@'%%' IDENTIFIED WITH '%s' AS '%s'", badUser, plugin, h))
			require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrPasswordFormat), "CREATE USER plugin=%s hash=%q err=%v", plugin, h, err)
			tk.MustQuery(fmt.Sprintf("SELECT user FROM mysql.user WHERE user = '%s'", badUser)).Check(testkit.Rows())

			err = tk.ExecToErr(fmt.Sprintf("ALTER USER '%s'@'%%' IDENTIFIED WITH '%s' AS '%s'", user, plugin, h))
			require.Truef(t, terror.ErrorEqual(err, exeerrors.ErrPasswordFormat), "ALTER USER plugin=%s hash=%q err=%v", plugin, h, err)
			tk.MustQuery(fmt.Sprintf("SELECT authentication_string FROM mysql.user WHERE user = '%s'", user)).Check(testkit.Rows(keepHash))
		}
	}
}
