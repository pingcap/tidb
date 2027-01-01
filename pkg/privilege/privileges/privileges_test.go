// Copyright 2015 PingCAP, Inc.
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

package privileges_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/mydump"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	semv1 "github.com/pingcap/tidb/pkg/util/sem"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	semv2 "github.com/pingcap/tidb/pkg/util/sem/v2"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/stretchr/testify/require"
)

func TestCheckDBPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'testcheck'@'localhost';`)
	rootTk.MustExec(`CREATE USER 'testcheck_tmp'@'localhost';`)

	tk := testkit.NewTestKit(t, store)
	activeRoles := make([]*auth.RoleIdentity, 0)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "testcheck", Hostname: "localhost"}, nil, nil, nil))
	pc := privilege.GetPrivilegeManager(tk.Session())
	require.False(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.SelectPriv))

	rootTk.MustExec(`GRANT SELECT ON *.* TO  'testcheck'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.SelectPriv))
	require.False(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.UpdatePriv))

	rootTk.MustExec(`GRANT Update ON test.* TO  'testcheck'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.UpdatePriv))

	activeRoles = append(activeRoles, &auth.RoleIdentity{Username: "testcheck", Hostname: "localhost"})
	rootTk.MustExec(`GRANT 'testcheck'@'localhost' TO 'testcheck_tmp'@'localhost';`)
	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "testcheck_tmp", Hostname: "localhost"}, nil, nil, nil))
	pc = privilege.GetPrivilegeManager(tk2.Session())
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.SelectPriv))
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.UpdatePriv))
}

func TestCheckTablePrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	t.Run("delete join privileges", func(t *testing.T) {
		root := testkit.NewTestKit(t, store)
		root.MustExec("create database delete_priv_a")
		root.MustExec("create database delete_priv_b")
		root.MustExec("create table delete_priv_a.t(id int)")
		root.MustExec("create table delete_priv_b.t(id int)")
		root.MustExec("insert into delete_priv_a.t values (1)")
		root.MustExec("insert into delete_priv_b.t values (1)")
		root.MustExec("create user 'delete_join'@'localhost'")
		root.MustExec("grant select,delete on delete_priv_a.* to 'delete_join'@'localhost'")
		for _, query := range []string{
			"delete a from delete_priv_a.t a join delete_priv_b.t b where a.id=b.id",
			"delete a from delete_priv_a.t a join delete_priv_b.t b on a.id=b.id",
			"delete a from delete_priv_a.t a join delete_priv_b.t b using(id)",
			"delete a from (delete_priv_a.t a join delete_priv_b.t b on a.id=b.id)",
			"delete a from delete_priv_b.t b join delete_priv_a.t a on a.id=b.id",
		} {
			t.Run(query, func(t *testing.T) {
				user := testkit.NewTestKit(t, store)
				require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "delete_join", Hostname: "localhost"}, nil, nil, nil))
				user.MustExec("begin")
				defer user.MustExec("rollback")
				user.MustGetErrCode(query, mysql.ErrColumnaccessDenied)
			})
		}
		user := testkit.NewTestKit(t, store)
		require.NoError(t, user.Session().Auth(&auth.UserIdentity{Username: "delete_join", Hostname: "localhost"}, nil, nil, nil))
		root.MustExec("grant select on delete_priv_b.* to 'delete_join'@'localhost'")
		user.MustExec("begin")
		user.MustExec("delete a from delete_priv_a.t a join delete_priv_b.t b on a.id=b.id")
		require.Equal(t, uint64(1), user.Session().GetSessionVars().StmtCtx.AffectedRows())
		user.MustExec("rollback")
		root.MustExec("revoke select on delete_priv_a.* from 'delete_join'@'localhost'")
		// Keep DELETE-only access for unqualified single-table forms, without the fast path.
		user.MustExec("set tidb_opt_fix_control='52592:ON'")
		for _, query := range []string{
			"delete from delete_priv_a.t",
			"delete a from delete_priv_a.t a",
			"delete from a using delete_priv_a.t a",
			"delete a from (delete_priv_a.t a)",
			"delete from a using (delete_priv_a.t a)",
		} {
			user.MustExec("begin")
			user.MustExec(query)
			require.Equal(t, uint64(1), user.Session().GetSessionVars().StmtCtx.AffectedRows())
			user.MustExec("rollback")
		}
		user.MustGetErrCode("delete a from delete_priv_a.t a join delete_priv_a.t b on a.id=b.id", mysql.ErrColumnaccessDenied)
		root.MustQuery("select * from delete_priv_a.t").Check(testkit.Rows("1"))
	})

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'test1'@'localhost';`)
	rootTk.MustExec(`CREATE USER 'test1_tmp'@'localhost';`)

	tk := testkit.NewTestKit(t, store)
	activeRoles := make([]*auth.RoleIdentity, 0)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test1", Hostname: "localhost"}, nil, nil, nil))
	pc := privilege.GetPrivilegeManager(tk.Session())
	require.False(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.SelectPriv))

	rootTk.MustExec(`GRANT SELECT ON *.* TO  'test1'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.SelectPriv))
	require.False(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.UpdatePriv))

	rootTk.MustExec(`GRANT Update ON test.* TO  'test1'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.UpdatePriv))
	require.False(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.IndexPriv))

	activeRoles = append(activeRoles, &auth.RoleIdentity{Username: "test1", Hostname: "localhost"})
	tk2 := testkit.NewTestKit(t, store)
	rootTk.MustExec(`GRANT 'test1'@'localhost' TO 'test1_tmp'@'localhost';`)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "test1_tmp", Hostname: "localhost"}, nil, nil, nil))
	pc2 := privilege.GetPrivilegeManager(tk2.Session())
	require.True(t, pc2.RequestVerification(activeRoles, "test", "test", "", mysql.SelectPriv))
	require.True(t, pc2.RequestVerification(activeRoles, "test", "test", "", mysql.UpdatePriv))
	require.False(t, pc2.RequestVerification(activeRoles, "test", "test", "", mysql.IndexPriv))

	rootTk.MustExec(`GRANT Index ON test.test TO  'test1'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "test", "", mysql.IndexPriv))
	require.True(t, pc2.RequestVerification(activeRoles, "test", "test", "", mysql.IndexPriv))
}

func TestCheckViewPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("use test")
	rootTk.MustExec(`CREATE USER 'vuser'@'localhost';`)
	rootTk.MustExec(`CREATE VIEW v AS SELECT * FROM test;`)

	tk := testkit.NewTestKit(t, store)
	activeRoles := make([]*auth.RoleIdentity, 0)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "vuser", Hostname: "localhost"}, nil, nil, nil))
	pc := privilege.GetPrivilegeManager(tk.Session())
	require.False(t, pc.RequestVerification(activeRoles, "test", "v", "", mysql.SelectPriv))

	rootTk.MustExec(`GRANT SELECT ON test.v TO 'vuser'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "v", "", mysql.SelectPriv))
	require.False(t, pc.RequestVerification(activeRoles, "test", "v", "", mysql.ShowViewPriv))

	rootTk.MustExec(`GRANT SHOW VIEW ON test.v TO 'vuser'@'localhost';`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "v", "", mysql.SelectPriv))
	require.True(t, pc.RequestVerification(activeRoles, "test", "v", "", mysql.ShowViewPriv))
}

func TestCheckPrivilegeWithRoles(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'test_role'@'localhost';`)
	rootTk.MustExec(`CREATE ROLE r_1, r_2, r_3;`)
	rootTk.MustExec(`GRANT r_1, r_2, r_3 TO 'test_role'@'localhost';`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_role", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`SET ROLE r_1, r_2;`)
	rootTk.MustExec(`SET DEFAULT ROLE r_1 TO 'test_role'@'localhost';`)
	// test bogus role for current user.
	err := tk.ExecToErr(`SET DEFAULT ROLE roledoesnotexist TO 'test_role'@'localhost';`)
	require.True(t, terror.ErrorEqual(err, exeerrors.ErrRoleNotGranted))

	rootTk.MustExec(`GRANT SELECT ON test.* TO r_1;`)
	pc := privilege.GetPrivilegeManager(tk.Session())
	activeRoles := tk.Session().GetSessionVars().ActiveRoles
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.SelectPriv))
	require.False(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.UpdatePriv))
	rootTk.MustExec(`GRANT UPDATE ON test.* TO r_2;`)
	require.True(t, pc.RequestVerification(activeRoles, "test", "", "", mysql.UpdatePriv))

	tk.MustExec(`SET ROLE NONE;`)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().ActiveRoles))
	tk.MustExec(`SET ROLE DEFAULT;`)
	require.Equal(t, 1, len(tk.Session().GetSessionVars().ActiveRoles))
	tk.MustExec(`SET ROLE ALL;`)
	require.Equal(t, 3, len(tk.Session().GetSessionVars().ActiveRoles))
	tk.MustExec(`SET ROLE ALL EXCEPT r_1, r_2;`)
	require.Equal(t, 1, len(tk.Session().GetSessionVars().ActiveRoles))

	t.Run("role account lookup", func(t *testing.T) {
		rootTk.MustExec(`CREATE ROLE 'r_acct'@'%'`)
		rootTk.MustExec(`GRANT SELECT ON test.* TO 'r_acct'@'%'`)
		rootTk.MustExec(`CREATE USER 'role_acct'@'%', 'role_acct'@'127.0.0.1'`)
		rootTk.MustExec(`GRANT ROLE_ADMIN, BACKUP_ADMIN ON *.* TO 'role_acct'@'%'`)
		rootTk.MustExec(`GRANT 'r_acct'@'%' TO 'role_acct'@'%'`)
		rootTk.MustExec(`SET DEFAULT ROLE 'r_acct'@'%' TO 'role_acct'@'%'`)

		tkExact := testkit.NewTestKit(t, store)
		require.NoError(t, tkExact.Session().Auth(&auth.UserIdentity{Username: "role_acct", Hostname: "127.0.0.1"}, nil, nil, nil))
		pcExact := privilege.GetPrivilegeManager(tkExact.Session())
		require.Empty(t, tkExact.Session().GetSessionVars().ActiveRoles)
		require.Empty(t, pcExact.GetDefaultRoles(context.Background(), "role_acct", "127.0.0.1"))
		require.False(t, pcExact.HasExplicitlyGrantedDynamicPrivilege(nil, "ROLE_ADMIN", false))
		require.False(t, pcExact.HasExplicitlyGrantedDynamicPrivilege(nil, "BACKUP_ADMIN", false))
		require.False(t, pcExact.RequestDynamicVerification(nil, "ROLE_ADMIN", false))
		require.False(t, pcExact.RequestDynamicVerification(nil, "BACKUP_ADMIN", false))
		require.Error(t, tkExact.ExecToErr("GRANT 'r_acct'@'%' TO 'role_acct'@'127.0.0.1'"))
		tkExact.MustQuery("SELECT GRANTEE, PRIVILEGE_TYPE FROM INFORMATION_SCHEMA.USER_PRIVILEGES ORDER BY GRANTEE, PRIVILEGE_TYPE").Check(testkit.Rows(
			"'role_acct'@'127.0.0.1' USAGE",
		))
		require.False(t, pcExact.RequestDynamicVerificationWithUser(context.Background(), "ROLE_ADMIN", false, &auth.UserIdentity{Username: "role_acct", Hostname: "127.0.0.1"}))
		require.True(t, pcExact.RequestDynamicVerificationWithUser(context.Background(), "ROLE_ADMIN", false, &auth.UserIdentity{Username: "role_acct", Hostname: "%"}))
		require.True(t, pcExact.RequestDynamicVerificationWithUser(context.Background(), "ROLE_ADMIN", false, &auth.UserIdentity{Username: "role_acct", Hostname: "10.0.0.1"}))

		tkWild := testkit.NewTestKit(t, store)
		require.NoError(t, tkWild.Session().Auth(&auth.UserIdentity{Username: "role_acct", Hostname: "10.0.0.1"}, nil, nil, nil))
		pcWild := privilege.GetPrivilegeManager(tkWild.Session())
		require.Len(t, tkWild.Session().GetSessionVars().ActiveRoles, 1)
		require.True(t, pcWild.HasExplicitlyGrantedDynamicPrivilege(nil, "ROLE_ADMIN", false))
		require.True(t, pcWild.HasExplicitlyGrantedDynamicPrivilege(nil, "BACKUP_ADMIN", false))
		tkWild.MustQuery("SELECT GRANTEE, PRIVILEGE_TYPE FROM INFORMATION_SCHEMA.USER_PRIVILEGES ORDER BY GRANTEE, PRIVILEGE_TYPE").Check(testkit.Rows(
			"'role_acct'@'%' BACKUP_ADMIN",
			"'role_acct'@'%' ROLE_ADMIN",
			"'role_acct'@'%' USAGE",
		))

		rootTk.MustExec(`GRANT BACKUP_ADMIN ON *.* TO 'role_acct'@'127.0.0.1'`)
		require.True(t, pcExact.HasExplicitlyGrantedDynamicPrivilege(nil, "BACKUP_ADMIN", false))
		require.False(t, pcExact.HasExplicitlyGrantedDynamicPrivilege(nil, "ROLE_ADMIN", false))

		rootTk.MustExec(`CREATE USER 'role_case'@'example.com', 'role_case'@'%'`)
		rootTk.MustExec(`GRANT ROLE_ADMIN ON *.* TO 'role_case'@'%'`)
		rootTk.MustExec(`INSERT INTO mysql.global_grants (USER, HOST, PRIV, WITH_GRANT_OPTION) VALUES ('role_case', 'Example.COM', 'BACKUP_ADMIN', 'N')`)
		rootTk.MustExec(`FLUSH PRIVILEGES`)
		tkCase := testkit.NewTestKit(t, store)
		require.NoError(t, tkCase.Session().Auth(&auth.UserIdentity{Username: "role_case", Hostname: "example.com"}, nil, nil, nil))
		pcCase := privilege.GetPrivilegeManager(tkCase.Session())
		require.True(t, pcCase.HasExplicitlyGrantedDynamicPrivilege(nil, "BACKUP_ADMIN", false))
		require.False(t, pcCase.HasExplicitlyGrantedDynamicPrivilege(nil, "ROLE_ADMIN", false))
		require.True(t, pcCase.RequestDynamicVerificationWithUser(context.Background(), "BACKUP_ADMIN", false, &auth.UserIdentity{Username: "role_case", Hostname: "EXAMPLE.COM"}))
		require.False(t, pcCase.RequestDynamicVerificationWithUser(context.Background(), "ROLE_ADMIN", false, &auth.UserIdentity{Username: "role_case", Hostname: "EXAMPLE.COM"}))

		rootTk.MustExec("CREATE USER 'role_unicode'@'localhost', 'role_unicode'@'localho\u017ft'")
		rootTk.MustExec("GRANT BACKUP_ADMIN ON *.* TO 'role_unicode'@'localho\u017ft'")
		tkUnicode := testkit.NewTestKit(t, store)
		require.NoError(t, tkUnicode.Session().Auth(&auth.UserIdentity{Username: "role_unicode", Hostname: "localhost"}, nil, nil, nil))
		pcUnicode := privilege.GetPrivilegeManager(tkUnicode.Session())
		require.False(t, pcUnicode.HasExplicitlyGrantedDynamicPrivilege(nil, "BACKUP_ADMIN", false))
		require.False(t, pcUnicode.RequestDynamicVerificationWithUser(context.Background(), "BACKUP_ADMIN", false, &auth.UserIdentity{Username: "role_unicode", Hostname: "localhost"}))
		require.True(t, pcUnicode.RequestDynamicVerificationWithUser(context.Background(), "BACKUP_ADMIN", false, &auth.UserIdentity{Username: "role_unicode", Hostname: "localho\u017ft"}))

		rootTk.MustExec(`CREATE DATABASE role_view_db`)
		rootTk.MustExec(`CREATE TABLE role_view_db.t (a INT)`)
		rootTk.MustExec(`INSERT INTO role_view_db.t VALUES (1)`)
		rootTk.MustExec(`CREATE ROLE 'r_view'@'%'`)
		rootTk.MustExec(`GRANT SELECT ON role_view_db.t TO 'r_view'@'%'`)
		rootTk.MustExec(`CREATE USER 'role_view'@'%', 'role_view'@'127.0.0.1', 'role_invoker'@'%'`)
		rootTk.MustExec(`GRANT 'r_view'@'%' TO 'role_view'@'%'`)
		rootTk.MustExec(`SET DEFAULT ROLE 'r_view'@'%' TO 'role_view'@'%'`)
		rootTk.MustExec(`GRANT CREATE VIEW ON role_view_db.* TO 'role_view'@'%', 'role_view'@'127.0.0.1'`)
		rootTk.MustExec(`GRANT SELECT ON role_view_db.t TO 'role_view'@'127.0.0.1'`)
		rootTk.MustExec(`GRANT SELECT ON role_view_db.* TO 'role_invoker'@'%'`)

		tkViewWild := testkit.NewTestKit(t, store)
		require.NoError(t, tkViewWild.Session().Auth(&auth.UserIdentity{Username: "role_view", Hostname: "10.0.0.2"}, nil, nil, nil))
		tkViewWild.MustExec(`CREATE VIEW role_view_db.v_wild AS SELECT a FROM role_view_db.t`)

		tkViewExact := testkit.NewTestKit(t, store)
		require.NoError(t, tkViewExact.Session().Auth(&auth.UserIdentity{Username: "role_view", Hostname: "127.0.0.1"}, nil, nil, nil))
		tkViewExact.MustExec(`CREATE VIEW role_view_db.v_exact AS SELECT a FROM role_view_db.t`)
		rootTk.MustExec(`REVOKE SELECT ON role_view_db.t FROM 'role_view'@'127.0.0.1'`)

		tkInvoker := testkit.NewTestKit(t, store)
		require.NoError(t, tkInvoker.Session().Auth(&auth.UserIdentity{Username: "role_invoker", Hostname: "127.0.0.1"}, nil, nil, nil))
		tkInvoker.MustQuery(`SELECT a FROM role_view_db.v_wild`).Check(testkit.Rows("1"))
		require.Error(t, tkInvoker.ExecToErr(`SELECT a FROM role_view_db.v_exact`))

		rootTk.MustExec(`CREATE USER 'role_empty'@'', 'role_empty'@'10.0.%'`)
		rootTk.MustExec(`GRANT ROLE_ADMIN ON *.* TO 'role_empty'@'10.0.%'`)
		require.False(t, pcExact.RequestDynamicVerificationWithUser(context.Background(), "ROLE_ADMIN", false, &auth.UserIdentity{
			Username:     "role_empty",
			Hostname:     "10.0.1.2",
			AuthUsername: "role_empty",
			AuthHostname: "",
		}))

		rootTk.MustExec(`CREATE ROLE 'r_drop'@'%'`)
		rootTk.MustExec(`CREATE USER 'role_drop'@'%', 'role_drop'@'127.0.0.1'`)
		rootTk.MustExec(`GRANT SUPER, SELECT ON *.* TO 'role_drop'@'%'`)
		rootTk.MustExec(`GRANT 'r_drop'@'%' TO 'role_drop'@'%'`)
		tkDrop := testkit.NewTestKit(t, store)
		require.NoError(t, tkDrop.Session().Auth(&auth.UserIdentity{Username: "role_drop", Hostname: "127.0.0.1"}, nil, nil, nil))
		pcDrop := privilege.GetPrivilegeManager(tkDrop.Session())
		rootTk.MustExec(`DROP USER 'role_drop'@'127.0.0.1'`)
		require.False(t, pcDrop.RequestVerification(nil, "", "", "", mysql.SuperPriv))
		require.False(t, pcDrop.RequestVerification(nil, "role_view_db", "t", "", mysql.SelectPriv))
		require.False(t, pcDrop.RequestDynamicVerification(nil, "ROLE_ADMIN", false))
		require.False(t, pcDrop.DBIsVisible(nil, "role_view_db"))
		require.Error(t, tkDrop.ExecToErr(`SET ROLE 'r_drop'@'%'`))

		rootTk.MustExec(`CREATE ROLE 'r_pat'@'%'`)
		rootTk.MustExec(`CREATE USER 'role_pat'@'10.0._', 'role_pat'@'10.0.%'`)
		rootTk.MustExec(`GRANT SUPER, SELECT ON *.* TO 'role_pat'@'10.0._'`)
		rootTk.MustExec(`GRANT 'r_pat'@'%' TO 'role_pat'@'10.0._'`)
		tkPat := testkit.NewTestKit(t, store)
		require.NoError(t, tkPat.Session().Auth(&auth.UserIdentity{Username: "role_pat", Hostname: "10.0.123"}, nil, nil, nil))
		pcPat := privilege.GetPrivilegeManager(tkPat.Session())
		require.False(t, pcPat.RequestVerification(nil, "", "", "", mysql.SuperPriv))
		require.False(t, pcPat.RequestVerification(nil, "role_view_db", "t", "", mysql.SelectPriv))
		require.False(t, pcPat.RequestDynamicVerification(nil, "ROLE_ADMIN", false))
		require.False(t, pcPat.DBIsVisible(nil, "role_view_db"))
		require.Error(t, tkPat.ExecToErr(`SET ROLE 'r_pat'@'%'`))
	})

	// Column Privilege
	rootTk.MustExec("CREATE USER u")
	rootTk.MustExec("CREATE ROLE r")
	rootTk.MustExec("USE test")
	rootTk.MustExec("CREATE TABLE t (a int, b int, c int);")
	rootTk.MustExec("GRANT SELECT(a) ON t TO r;")
	rootTk.MustExec("GRANT r TO u;")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u", Hostname: "%"}, nil, nil, nil))
	tk.MustGetErrCode("SELECT a FROM test.t;", mysql.ErrColumnaccessDenied)
	tk.MustExec("SET ROLE r;")
	tk.MustQuery("SELECT a FROM test.t;")
	tk.MustGetErrCode("SELECT b FROM test.t;", mysql.ErrColumnaccessDenied)
}

// TestErrorMessage checks that the identity in error messages matches the mysql.user table one.
// MySQL is inconsistent in its error messages, as some match the loginHost and others the
// identity from mysql.user. In TiDB we now use the identity from mysql.user in error messages
// for consistency.
func TestErrorMessage(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER wildcard`)
	rootTk.MustExec(`CREATE USER specifichost@192.168.1.1`)
	rootTk.MustExec(`GRANT SELECT on test.* TO wildcard`)
	rootTk.MustExec(`GRANT SELECT on test.* TO specifichost@192.168.1.1`)

	wildTk := testkit.NewTestKit(t, store)

	// The session.Auth() func will populate the AuthUsername and AuthHostname fields.
	// We don't have to explicitly specify them.
	require.NoError(t, wildTk.Session().Auth(&auth.UserIdentity{Username: "wildcard", Hostname: "192.168.1.1"}, nil, nil, nil))
	require.EqualError(t, wildTk.ExecToErr("use mysql;"), "[executor:1044]Access denied for user 'wildcard'@'%' to database 'mysql'")

	specificTk := testkit.NewTestKit(t, store)
	require.NoError(t, specificTk.Session().Auth(&auth.UserIdentity{Username: "specifichost", Hostname: "192.168.1.1"}, nil, nil, nil))
	require.EqualError(t, specificTk.ExecToErr("use mysql;"), "[executor:1044]Access denied for user 'specifichost'@'192.168.1.1' to database 'mysql'")
}

func TestDropTablePrivileges(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	ctx, _ := tk.Session().(sessionctx.Context)
	tk.MustExec(`CREATE TABLE todrop(c int);`)
	// ctx.GetSessionVars().User = "root@localhost"
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`CREATE USER 'drop'@'localhost';`)
	tk.MustExec(`GRANT Select ON test.todrop TO  'drop'@'localhost';`)

	// ctx.GetSessionVars().User = "drop@localhost"
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "drop", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`SELECT * FROM todrop;`)
	require.Error(t, tk.ExecToErr("DROP TABLE todrop;"))

	tk = testkit.NewTestKit(t, store)
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "root", Hostname: "localhost"}
	tk.MustExec(`GRANT Drop ON test.todrop TO  'drop'@'localhost';`)

	tk = testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	ctx.GetSessionVars().User = &auth.UserIdentity{Username: "drop", Hostname: "localhost"}
	tk.MustExec(`DROP TABLE todrop;`)
}

func TestAlterUserStmt(t *testing.T) {
	testAlterUserStmt(t, sem.V1)
	testAlterUserStmt(t, sem.V2)
}

func testAlterUserStmt(t *testing.T, semVer string) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)

	// high privileged user setting password for other user (passes)
	tk.MustExec("CREATE USER superuser2, nobodyuser2, nobodyuser3, nobodyuser4, nobodyuser5, semuser1, semuser2, semuser3, semuser4")
	tk.MustExec("GRANT ALL ON *.* TO superuser2")
	tk.MustExec("GRANT CREATE USER ON *.* TO nobodyuser2")
	tk.MustExec("GRANT SYSTEM_USER ON *.* TO nobodyuser4")
	tk.MustExec("GRANT UPDATE ON mysql.user TO nobodyuser5, semuser1")
	tk.MustExec("GRANT RESTRICTED_TABLES_ADMIN ON *.* TO semuser1")
	tk.MustExec("GRANT RESTRICTED_USER_ADMIN ON *.* TO semuser1, semuser2, semuser3")
	tk.MustExec("GRANT SYSTEM_USER ON *.* to semuser3") // user is both restricted + has SYSTEM_USER (or super)

	defer sem.SwitchToSEMForTest(t, semVer)()

	// When SEM is enabled, even though we have UPDATE privilege on mysql.user, it explicitly
	// denies writeable privileges to system schemas unless RESTRICTED_TABLES_ADMIN is granted.
	// so the previous method of granting to the table instead of CREATE USER will fail now.
	// This is intentional because SEM plugs directly into the privilege manager to DENY
	// any request for UpdatePriv on mysql.user even if the privilege exists in the internal mysql.user table.

	// UpdatePriv on mysql.user
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "nobodyuser5", Hostname: "localhost"}, nil, nil, nil))
	err := tk.ExecToErr("ALTER USER 'nobodyuser2' IDENTIFIED BY 'newpassword'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")

	// actual CreateUserPriv
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "nobodyuser2", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec("ALTER USER 'nobodyuser2' IDENTIFIED BY ''")
	tk.MustExec("ALTER USER 'nobodyuser3' IDENTIFIED BY ''")

	// UpdatePriv on mysql.user but also has RESTRICTED_TABLES_ADMIN
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "semuser1", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec("ALTER USER 'nobodyuser2' IDENTIFIED BY ''")
	tk.MustExec("ALTER USER 'nobodyuser3' IDENTIFIED BY ''")

	// As it has (RESTRICTED_TABLES_ADMIN + UpdatePriv on mysql.user) + RESTRICTED_USER_ADMIN it can modify other restricted_user_admins like semuser2
	// and it can modify semuser3 because RESTRICTED_USER_ADMIN does not also need SYSTEM_USER
	tk.MustExec("ALTER USER 'semuser1' IDENTIFIED BY ''")
	tk.MustExec("ALTER USER 'semuser2' IDENTIFIED BY ''")
	tk.MustExec("ALTER USER 'semuser3' IDENTIFIED BY ''")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "superuser2", Hostname: "localhost"}, nil, nil, nil))
	err = tk.ExecToErr("ALTER USER 'semuser1' IDENTIFIED BY 'newpassword'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "semuser4", Hostname: "localhost"}, nil, nil, nil))
	// has restricted_user_admin but not CREATE USER or (update on mysql.user + RESTRICTED_TABLES_ADMIN)
	tk.MustExec("ALTER USER 'semuser4' IDENTIFIED BY ''") // can modify self
	err = tk.ExecToErr("ALTER USER 'nobodyuser3' IDENTIFIED BY 'newpassword'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")
	err = tk.ExecToErr("ALTER USER 'semuser1' IDENTIFIED BY 'newpassword'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")
	err = tk.ExecToErr("ALTER USER 'semuser3' IDENTIFIED BY 'newpassword'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation")
}

func TestShowViewPriv(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`DROP VIEW IF EXISTS test.v`)
	tk.MustExec(`CREATE VIEW test.v AS SELECT 1`)
	tk.MustExec("CREATE USER vnobody, vshowview, vselect, vshowandselect")
	tk.MustExec("GRANT SHOW VIEW ON test.v TO vshowview")
	tk.MustExec("GRANT SELECT ON test.v TO vselect")
	tk.MustExec("GRANT SHOW VIEW, SELECT ON test.v TO vshowandselect")

	tests := []struct {
		userName     string
		showViewErr  string
		showTableErr string
		explainErr   string
		explainRes   string
		descErr      string
		descRes      string
		tablesNum    string
		columnsNum   string
	}{
		{"vnobody",
			"[planner:1142]SELECT command denied to user 'vnobody'@'%' for table 'v'",
			"[planner:1142]SHOW VIEW command denied to user 'vnobody'@'%' for table 'v'",
			"[executor:1142]SELECT command denied to user 'vnobody'@'%' for table 'v'",
			"",
			"[executor:1142]SELECT command denied to user 'vnobody'@'%' for table 'v'",
			"",
			"0",
			"0",
		},
		{"vshowview",
			"[planner:1142]SELECT command denied to user 'vshowview'@'%' for table 'v'",
			"",
			"[executor:1142]SELECT command denied to user 'vshowview'@'%' for table 'v'",
			"",
			"[executor:1142]SELECT command denied to user 'vshowview'@'%' for table 'v'",
			"",
			"1",
			"0",
		},
		{"vselect",
			"[planner:1142]SHOW VIEW command denied to user 'vselect'@'%' for table 'v'",
			"[planner:1142]SHOW VIEW command denied to user 'vselect'@'%' for table 'v'",
			"",
			"1 bigint(1) NO  <nil> ",
			"",
			"1 bigint(1) NO  <nil> ",
			"1",
			"1",
		},
		{"vshowandselect",
			"",
			"",
			"",
			"1 bigint(1) NO  <nil> ",
			"",
			"1 bigint(1) NO  <nil> ",
			"1",
			"1",
		},
	}

	for _, test := range tests {
		tk.Session().Auth(&auth.UserIdentity{Username: test.userName, Hostname: "localhost"}, nil, nil, nil)
		err := tk.ExecToErr("SHOW CREATE VIEW test.v")
		if test.showViewErr != "" {
			require.EqualError(t, err, test.showViewErr, test)
		} else {
			require.NoError(t, err, test)
		}
		err = tk.ExecToErr("SHOW CREATE TABLE test.v")
		if test.showTableErr != "" {
			require.EqualError(t, err, test.showTableErr, test)
		} else {
			require.NoError(t, err, test)
		}
		if test.explainErr != "" {
			err = tk.QueryToErr("explain test.v")
			require.EqualError(t, err, test.explainErr, test)
		} else {
			tk.MustQuery("explain test.v").Check(testkit.Rows(test.explainRes))
		}
		if test.descErr != "" {
			err = tk.QueryToErr("desc test.v")
			require.EqualError(t, err, test.descErr, test)
		} else {
			tk.MustQuery("desc test.v").Check(testkit.Rows(test.descRes))
		}
		tk.MustQuery("select count(*) from information_schema.tables where table_schema='test' and table_name='v'").Check(testkit.Rows(test.tablesNum))
		tk.MustQuery("select count(*) from information_schema.columns where table_schema='test' and table_name='v'").Check(testkit.Rows(test.columnsNum))
	}
}

func TestCheckCertBasedAuth(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	t.Run("uses the matched host pattern for TLS", func(t *testing.T) {
		admin := testkit.NewTestKit(t, store)
		admin.MustExec(`CREATE USER 'tls_host_pattern'@'%' REQUIRE X509`)
		admin.MustExec(`CREATE USER 'tls_host_pattern'@'192.0.2.%' REQUIRE SSL`)

		se := testkit.NewTestKit(t, store).Session()
		user := &auth.UserIdentity{Username: "tls_host_pattern", Hostname: "192.0.2.10"}
		require.Error(t, se.Auth(user, nil, nil, nil))

		se.GetSessionVars().TLSConnectionState = &tls.ConnectionState{}
		require.NoError(t, se.Auth(user, nil, nil, nil))
		require.Equal(t, "192.0.2.%", user.AuthHostname)
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'r1'@'localhost';`)
	tk.MustExec(`CREATE USER 'r2'@'localhost' require none;`)
	tk.MustExec(`CREATE USER 'r3'@'localhost' require ssl;`)
	tk.MustExec(`CREATE USER 'r4'@'localhost' require x509;`)
	tk.MustExec(`CREATE USER 'r5'@'localhost' require issuer '/C=US/ST=California/L=San Francisco/O=PingCAP/OU=TiDB/CN=TiDB admin'
		subject '/C=ZH/ST=Beijing/L=Haidian/O=PingCAP.Inc/OU=TiDB/CN=tester1' cipher 'TLS_AES_128_GCM_SHA256'`)
	tk.MustExec(`CREATE USER 'r6'@'localhost' require issuer '/C=US/ST=California/L=San Francisco/O=PingCAP/OU=TiDB/CN=TiDB admin'
		subject '/C=ZH/ST=Beijing/L=Haidian/O=PingCAP.Inc/OU=TiDB/CN=tester1'`)
	tk.MustExec(`CREATE USER 'r7_issuer_only'@'localhost' require issuer '/C=US/ST=California/L=San Francisco/O=PingCAP/OU=TiDB/CN=TiDB admin'`)
	tk.MustExec(`CREATE USER 'r8_subject_only'@'localhost' require subject '/C=ZH/ST=Beijing/L=Haidian/O=PingCAP.Inc/OU=TiDB/CN=tester1'`)
	tk.MustExec(`CREATE USER 'r9_subject_disorder'@'localhost' require subject '/ST=Beijing/C=ZH/L=Haidian/O=PingCAP.Inc/OU=TiDB/CN=tester1'`)
	tk.MustExec(`CREATE USER 'r10_issuer_disorder'@'localhost' require issuer '/ST=California/C=US/L=San Francisco/O=PingCAP/OU=TiDB/CN=TiDB admin'`)
	tk.MustExec(`CREATE USER 'r11_cipher_only'@'localhost' require cipher 'TLS_AES_256_GCM_SHA384'`)
	tk.MustExec(`CREATE USER 'r12_old_tidb_user'@'localhost'`)
	tk.MustExec("DELETE FROM mysql.global_priv WHERE `user` = 'r12_old_tidb_user' and `host` = 'localhost'")
	tk.MustExec(`CREATE USER 'r13_broken_user'@'localhost'require issuer '/C=US/ST=California/L=San Francisco/O=PingCAP/OU=TiDB/CN=TiDB admin'
		subject '/C=ZH/ST=Beijing/L=Haidian/O=PingCAP.Inc/OU=TiDB/CN=tester1'`)
	tk.MustExec("UPDATE mysql.global_priv set priv = 'abc' where `user` = 'r13_broken_user' and `host` = 'localhost'")
	tk.MustExec(`CREATE USER 'r14_san_only_pass'@'localhost' require san 'URI:spiffe://mesh.pingcap.com/ns/timesh/sa/me1'`)
	tk.MustExec(`CREATE USER 'r15_san_only_fail'@'localhost' require san 'URI:spiffe://mesh.pingcap.com/ns/timesh/sa/me2'`)

	defer func() {
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
		tk.MustExec("drop user 'r1'@'localhost'")
		tk.MustExec("drop user 'r2'@'localhost'")
		tk.MustExec("drop user 'r3'@'localhost'")
		tk.MustExec("drop user 'r4'@'localhost'")
		tk.MustExec("drop user 'r5'@'localhost'")
		tk.MustExec("drop user 'r6'@'localhost'")
		tk.MustExec("drop user 'r7_issuer_only'@'localhost'")
		tk.MustExec("drop user 'r8_subject_only'@'localhost'")
		tk.MustExec("drop user 'r9_subject_disorder'@'localhost'")
		tk.MustExec("drop user 'r10_issuer_disorder'@'localhost'")
		tk.MustExec("drop user 'r11_cipher_only'@'localhost'")
		tk.MustExec("drop user 'r12_old_tidb_user'@'localhost'")
		tk.MustExec("drop user 'r13_broken_user'@'localhost'")
		tk.MustExec("drop user 'r14_san_only_pass'@'localhost'")
		tk.MustExec("drop user 'r15_san_only_fail'@'localhost'")
	}()

	// test without ssl or ca
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r1", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r2", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r3", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r4", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))

	// test use ssl without ca
	tk.Session().GetSessionVars().TLSConnectionState = &tls.ConnectionState{VerifiedChains: nil}
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r1", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r2", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r3", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r4", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))

	// test use ssl with signed but info wrong ca.
	tk.Session().GetSessionVars().TLSConnectionState = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r1", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r2", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r3", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r4", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))

	// test a all pass case
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "US"),
				util.MockPkixAttribute(util.Province, "California"),
				util.MockPkixAttribute(util.Locality, "San Francisco"),
				util.MockPkixAttribute(util.Organization, "PingCAP"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "TiDB admin"),
			},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "ZH"),
				util.MockPkixAttribute(util.Province, "Beijing"),
				util.MockPkixAttribute(util.Locality, "Haidian"),
				util.MockPkixAttribute(util.Organization, "PingCAP.Inc"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "tester1"),
			},
		},
		tls.TLS_AES_128_GCM_SHA256, func(cert *x509.Certificate) {
			var url url.URL
			err := url.UnmarshalBinary([]byte("spiffe://mesh.pingcap.com/ns/timesh/sa/me1"))
			require.NoError(t, err)
			cert.URIs = append(cert.URIs, &url)
		})
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r1", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r2", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r3", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r4", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r14_san_only_pass", Hostname: "localhost"}, nil, nil, nil))

	// test require but give nothing
	tk.Session().GetSessionVars().TLSConnectionState = nil
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))

	// test mismatch cipher
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "US"),
				util.MockPkixAttribute(util.Province, "California"),
				util.MockPkixAttribute(util.Locality, "San Francisco"),
				util.MockPkixAttribute(util.Organization, "PingCAP"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "TiDB admin"),
			},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "ZH"),
				util.MockPkixAttribute(util.Province, "Beijing"),
				util.MockPkixAttribute(util.Locality, "Haidian"),
				util.MockPkixAttribute(util.Organization, "PingCAP.Inc"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "tester1"),
			},
		},
		tls.TLS_AES_256_GCM_SHA384)
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r5", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r6", Hostname: "localhost"}, nil, nil, nil)) // not require cipher
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r11_cipher_only", Hostname: "localhost"}, nil, nil, nil))

	// test only subject or only issuer
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "US"),
				util.MockPkixAttribute(util.Province, "California"),
				util.MockPkixAttribute(util.Locality, "San Francisco"),
				util.MockPkixAttribute(util.Organization, "PingCAP"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "TiDB admin"),
			},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "AZ"),
				util.MockPkixAttribute(util.Province, "Beijing"),
				util.MockPkixAttribute(util.Locality, "Shijingshang"),
				util.MockPkixAttribute(util.Organization, "CAPPing.Inc"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "tester2"),
			},
		},
		tls.TLS_AES_128_GCM_SHA256)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r7_issuer_only", Hostname: "localhost"}, nil, nil, nil))
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "AU"),
				util.MockPkixAttribute(util.Province, "California"),
				util.MockPkixAttribute(util.Locality, "San Francisco"),
				util.MockPkixAttribute(util.Organization, "PingCAP"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "TiDB admin2"),
			},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "ZH"),
				util.MockPkixAttribute(util.Province, "Beijing"),
				util.MockPkixAttribute(util.Locality, "Haidian"),
				util.MockPkixAttribute(util.Organization, "PingCAP.Inc"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "tester1"),
			},
		},
		tls.TLS_AES_128_GCM_SHA256)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r8_subject_only", Hostname: "localhost"}, nil, nil, nil))

	// test disorder issuer or subject
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "ZH"),
				util.MockPkixAttribute(util.Province, "Beijing"),
				util.MockPkixAttribute(util.Locality, "Haidian"),
				util.MockPkixAttribute(util.Organization, "PingCAP.Inc"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "tester1"),
			},
		},
		tls.TLS_AES_128_GCM_SHA256)
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r9_subject_disorder", Hostname: "localhost"}, nil, nil, nil))
	tk.Session().GetSessionVars().TLSConnectionState = connectionState(
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{
				util.MockPkixAttribute(util.Country, "US"),
				util.MockPkixAttribute(util.Province, "California"),
				util.MockPkixAttribute(util.Locality, "San Francisco"),
				util.MockPkixAttribute(util.Organization, "PingCAP"),
				util.MockPkixAttribute(util.OrganizationalUnit, "TiDB"),
				util.MockPkixAttribute(util.CommonName, "TiDB admin"),
			},
		},
		pkix.Name{
			Names: []pkix.AttributeTypeAndValue{},
		},
		tls.TLS_AES_128_GCM_SHA256)
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r10_issuer_disorder", Hostname: "localhost"}, nil, nil, nil))

	// test mismatch san
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r15_san_only_fail", Hostname: "localhost"}, nil, nil, nil))

	// test old data and broken data
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "r12_old_tidb_user", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r13_broken_user", Hostname: "localhost"}, nil, nil, nil))
}

func TestCheckCertBasedAuthWithURIWildcard(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	adminTK := testkit.NewTestKit(t, store)
	adminTK.MustExec(`CREATE USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'URI:spiffe://domain.com/bar'`)
	tk := testkit.NewTestKit(t, store)
	authWithSANs := func(uriSANs, dnsSANs []string, ipSANs [][]byte) error {
		tk.Session().GetSessionVars().TLSConnectionState = connectionState(
			pkix.Name{}, pkix.Name{}, tls.TLS_AES_128_GCM_SHA256, func(cert *x509.Certificate) {
				for _, uriSAN := range uriSANs {
					uri, err := url.Parse(uriSAN)
					require.NoError(t, err)
					cert.URIs = append(cert.URIs, uri)
				}
				cert.DNSNames = dnsSANs
				for _, ipSAN := range ipSANs {
					cert.IPAddresses = append(cert.IPAddresses, ipSAN)
				}
			})
		return tk.Session().Auth(&auth.UserIdentity{Username: "uri_san_wildcard", Hostname: "localhost"}, nil, nil, nil)
	}

	// A URI wildcard matches exactly one non-empty segment. Multiple URI
	// requirements remain alternatives.
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN
		'URI:spiffe://domain.com/no-match, URI:spiffe://domain.com/*/something/foo/*'`)
	require.NoError(t, authWithSANs([]string{"spiffe://domain.com/bar/something/foo/baz"}, nil, nil))
	require.NoError(t, authWithSANs([]string{"spiffe://domain.com/youpi/something/foo/yada"}, nil, nil))
	require.Error(t, authWithSANs([]string{"spiffe://domain.com/bar/extra/something/foo/baz"}, nil, nil))
	require.Error(t, authWithSANs([]string{"spiffe://domain.com//something/foo/baz"}, nil, nil))
	require.Error(t, authWithSANs([]string{"spiffe://domain.com/bar/something/foo/"}, nil, nil))
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'URI:spiffe://*/bar/*'`)
	require.Error(t, authWithSANs([]string{"spiffe://domain.com/bar/baz"}, nil, nil))

	// An asterisk has no special meaning unless it is the entire URI segment.
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'URI:spiffe://domain.com/foo*/bar'`)
	require.NoError(t, authWithSANs([]string{"spiffe://domain.com/foo*/bar"}, nil, nil))
	require.Error(t, authWithSANs([]string{"spiffe://domain.com/foobar/bar"}, nil, nil))

	// DNS and IP SAN requirements continue to use exact matching.
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'DNS:*.domain.com'`)
	require.NoError(t, authWithSANs(nil, []string{"*.domain.com"}, nil))
	require.Error(t, authWithSANs(nil, []string{"service.domain.com"}, nil))
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'IP:127.*'`)
	require.Error(t, authWithSANs(nil, nil, [][]byte{{127, 0, 0, 1}}))
	adminTK.MustExec(`ALTER USER 'uri_san_wildcard'@'localhost' REQUIRE SAN 'IP:127.0.0.1'`)
	require.NoError(t, authWithSANs(nil, nil, [][]byte{{127, 0, 0, 1}}))
}

func connectionState(issuer, subject pkix.Name, cipher uint16, opt ...func(c *x509.Certificate)) *tls.ConnectionState {
	cert := &x509.Certificate{Issuer: issuer, Subject: subject}
	for _, o := range opt {
		o(cert)
	}
	return &tls.ConnectionState{
		VerifiedChains: [][]*x509.Certificate{{cert}},
		CipherSuite:    cipher,
	}
}

func TestCheckAuthenticate(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'u1'@'localhost';`)
	tk.MustExec(`CREATE USER 'u2'@'localhost' identified by 'abc';`)
	tk.MustExec(`CREATE USER 'u3@example.com'@'localhost';`)
	tk.MustExec(`CREATE USER u4@localhost;`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "u2", Hostname: "localhost"}, nil, nil, nil))
	salt := []byte{85, 92, 45, 22, 58, 79, 107, 6, 122, 125, 58, 80, 12, 90, 103, 32, 90, 10, 74, 82}
	authentication := []byte{24, 180, 183, 225, 166, 6, 81, 102, 70, 248, 199, 143, 91, 204, 169, 9, 161, 171, 203, 33}
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u2", Hostname: "localhost"}, authentication, salt, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u3@example.com", Hostname: "localhost"}, nil, nil, nil))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u4", Hostname: "localhost"}, nil, nil, nil))

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("drop user 'u1'@'localhost'")
	tk1.MustExec("drop user 'u2'@'localhost'")
	tk1.MustExec("drop user 'u3@example.com'@'localhost'")
	tk1.MustExec("drop user u4@localhost")

	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "u2", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "u3@example.com", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "u4", Hostname: "localhost"}, nil, nil, nil))

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("create role 'r1'@'localhost'")
	tk2.MustExec("create role 'r2'@'localhost'")
	tk2.MustExec("create role 'r3@example.com'@'localhost'")
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r1", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r2", Hostname: "localhost"}, nil, nil, nil))
	require.Error(t, tk.Session().Auth(&auth.UserIdentity{Username: "r3@example.com", Hostname: "localhost"}, nil, nil, nil))

	tk1.MustExec("drop user 'r1'@'localhost'")
	tk1.MustExec("drop user 'r2'@'localhost'")
	tk1.MustExec("drop user 'r3@example.com'@'localhost'")
}

func TestUseDB(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	// high privileged user
	tk.MustExec("CREATE USER 'usesuper'")
	tk.MustExec("CREATE USER 'usenobody'")
	tk.MustExec("GRANT ALL ON *.* TO 'usesuper'")
	// without grant option
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usesuper", Hostname: "localhost", AuthUsername: "usesuper", AuthHostname: "%"}, nil, nil, nil))
	require.Error(t, tk.ExecToErr("GRANT SELECT ON mysql.* TO 'usenobody'"))
	// with grant option
	tk = testkit.NewTestKit(t, store)
	// high privileged user
	tk.MustExec("GRANT ALL ON *.* TO 'usesuper' WITH GRANT OPTION")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usesuper", Hostname: "localhost", AuthUsername: "usesuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("use mysql")
	// low privileged user
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usenobody", Hostname: "localhost", AuthUsername: "usenobody", AuthHostname: "%"}, nil, nil, nil))
	err := tk.ExecToErr("use mysql")
	require.Error(t, err)

	// try again after privilege granted
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usesuper", Hostname: "localhost", AuthUsername: "usesuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("GRANT SELECT ON mysql.* TO 'usenobody'")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usenobody", Hostname: "localhost", AuthUsername: "usenobody", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("use mysql")

	// test `use db` for role.
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "usesuper", Hostname: "localhost", AuthUsername: "usesuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec(`CREATE DATABASE app_db`)
	tk.MustExec(`CREATE ROLE 'app_developer'`)
	tk.MustExec(`GRANT ALL ON app_db.* TO 'app_developer'`)
	tk.MustExec(`CREATE USER 'dev'@'localhost'`)
	tk.MustExec(`GRANT 'app_developer' TO 'dev'@'localhost'`)
	tk.MustExec(`SET DEFAULT ROLE 'app_developer' TO 'dev'@'localhost'`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "dev", Hostname: "localhost", AuthUsername: "dev", AuthHostname: "localhost"}, nil, nil, nil))
	tk.MustExec("use app_db")
	err = tk.ExecToErr("use mysql")
	require.Error(t, err)
}

func TestConfigPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`DROP USER IF EXISTS tcd1`)
	tk.MustExec(`CREATE USER tcd1`)
	tk.MustExec(`GRANT ALL ON *.* to tcd1`)
	tk.MustExec(`DROP USER IF EXISTS tcd2`)
	tk.MustExec(`CREATE USER tcd2`)
	tk.MustExec(`GRANT ALL ON *.* to tcd2`)
	tk.MustExec(`REVOKE CONFIG ON *.* FROM tcd2`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "tcd1", Hostname: "localhost", AuthHostname: "tcd1", AuthUsername: "%"}, nil, nil, nil))
	tk.MustExec(`SHOW CONFIG`)
	tk.MustExec(`SET CONFIG TIKV testkey="testval"`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "tcd2", Hostname: "localhost", AuthHostname: "tcd2", AuthUsername: "%"}, nil, nil, nil))
	err := tk.ExecToErr(`SHOW CONFIG`)
	require.Error(t, err)
	require.Regexp(t, "you need \\(at least one of\\) the CONFIG privilege\\(s\\) for this operation$", err.Error())
	err = tk.ExecToErr(`SET CONFIG TIKV testkey="testval"`)
	require.Error(t, err)
	require.Regexp(t, "you need \\(at least one of\\) the CONFIG privilege\\(s\\) for this operation$", err.Error())
	tk.MustExec(`DROP USER tcd1, tcd2`)
}

func TestShowCreateTable(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER tsct1, tsct2, tsct3`)
	tk.MustExec(`GRANT select ON mysql.* to tsct2`)
	tk.MustExec(`GRANT create temporary tables on mysql.* to tsct3`)

	// should fail
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "tsct1", Hostname: "localhost", AuthUsername: "tsct1", AuthHostname: "%"}, nil, nil, nil))
	err := tk.ExecToErr(`SHOW CREATE TABLE mysql.user`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))

	// should pass
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "tsct2", Hostname: "localhost", AuthUsername: "tsct2", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec(`SHOW CREATE TABLE mysql.user`)

	// should fail
	// https://github.com/pingcap/tidb/issues/29281
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "tsct3", Hostname: "localhost", AuthUsername: "tsct3", AuthHostname: "%"}, nil, nil, nil))
	err = tk.ExecToErr(`SHOW CREATE TABLE mysql.user`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
}

func TestExchangePartitionChecksTargetTablePrivileges(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE exchange_src`)
	rootTk.MustExec(`CREATE DATABASE exchange_dst`)
	rootTk.MustExec(`CREATE TABLE exchange_src.pt (a int primary key) PARTITION BY RANGE (a) (
		PARTITION p0 VALUES LESS THAN (100),
		PARTITION p1 VALUES LESS THAN (200)
	)`)
	rootTk.MustExec(`CREATE TABLE exchange_dst.nt (a int primary key)`)
	rootTk.MustExec(`CREATE USER 'exchange_low'@'%'`)
	rootTk.MustExec(`GRANT ALTER, DROP ON exchange_src.* TO 'exchange_low'@'%'`)

	tk := testkit.NewTestKit(t, store)
	authLow := func() {
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
			Username: "exchange_low", Hostname: "%", AuthUsername: "exchange_low", AuthHostname: "%",
		}, nil, nil, nil))
	}
	exchange := func() error {
		authLow()
		return tk.ExecToErr(`ALTER TABLE exchange_src.pt EXCHANGE PARTITION p0 WITH TABLE exchange_dst.nt`)
	}

	// EXCHANGE PARTITION swaps the data of both tables, so to match MySQL it requires
	// ALTER, INSERT, CREATE and DROP on BOTH the partitioned table (pt) and the
	// non-partitioned table (nt). Grant them one missing privilege at a time and assert
	// each is enforced; in particular DROP on nt guards against destroying/replacing nt's
	// existing data without the DROP privilege.

	// Missing CREATE on the target table nt.
	err := exchange()
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.Contains(t, err.Error(), "CREATE command denied")
	require.Contains(t, err.Error(), "'nt'")

	// nt now has CREATE+INSERT, but the partitioned table pt still lacks INSERT.
	rootTk.MustExec(`GRANT CREATE, INSERT ON exchange_dst.* TO 'exchange_low'@'%'`)
	err = exchange()
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.Contains(t, err.Error(), "INSERT command denied")
	require.Contains(t, err.Error(), "'pt'")

	// pt now has INSERT+CREATE, but the target table nt still lacks ALTER.
	rootTk.MustExec(`GRANT INSERT, CREATE ON exchange_src.* TO 'exchange_low'@'%'`)
	err = exchange()
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.Contains(t, err.Error(), "ALTER command denied")
	require.Contains(t, err.Error(), "'nt'")

	// nt now has ALTER, but still lacks DROP: exchanging replaces nt's existing data, which
	// MySQL gates behind DROP on nt. Without DROP the statement must still be denied.
	rootTk.MustExec(`GRANT ALTER ON exchange_dst.* TO 'exchange_low'@'%'`)
	err = exchange()
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.Contains(t, err.Error(), "DROP command denied")
	require.Contains(t, err.Error(), "'nt'")

	// Full MySQL-aligned privilege set on both tables -> allowed.
	rootTk.MustExec(`GRANT DROP ON exchange_dst.* TO 'exchange_low'@'%'`)
	authLow()
	tk.MustExec(`ALTER TABLE exchange_src.pt EXCHANGE PARTITION p0 WITH TABLE exchange_dst.nt`)
}

func TestExchangePartitionRejectsReservedSystemTableTarget(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE DATABASE exchange_reserved`)
	tk.MustExec(`CREATE TABLE exchange_reserved.pt (a int primary key) PARTITION BY RANGE (a) (
		PARTITION p0 VALUES LESS THAN (100),
		PARTITION p1 VALUES LESS THAN (200)
	)`)

	for _, table := range []string{"mysql.tidb_ddl_job", "mysql.tidb_ddl_reorg", "mysql.tidb_ddl_history"} {
		t.Run(table, func(t *testing.T) {
			err := tk.ExecToErr(fmt.Sprintf("ALTER TABLE exchange_reserved.pt EXCHANGE PARTITION p0 WITH TABLE %s", table))
			require.Error(t, err)
			require.Contains(t, err.Error(), fmt.Sprintf("Exchange partition on system table '%s'", table))
		})
	}
}

func TestRenameTablesChecksAllPairsPrivileges(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE rename_priv_atk`)
	rootTk.MustExec(`CREATE DATABASE rename_priv_vic`)
	rootTk.MustExec(`CREATE USER 'rename_low'@'%'`)
	rootTk.MustExec(`GRANT ALL PRIVILEGES ON rename_priv_atk.* TO 'rename_low'@'%'`)
	rootTk.MustExec(`CREATE TABLE rename_priv_atk.pair0a (id INT)`)
	rootTk.MustExec(`CREATE TABLE rename_priv_atk.pair0b (id INT)`)
	rootTk.MustExec(`CREATE TABLE rename_priv_vic.secret (id INT)`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username:     "rename_low",
		Hostname:     "localhost",
		AuthUsername: "rename_low",
		AuthHostname: "%",
	}, nil, nil, nil))

	tk.MustGetErrCode(`RENAME TABLE rename_priv_atk.pair0a TO rename_priv_atk.pair0a_tmp,
		rename_priv_vic.secret TO rename_priv_atk.secret_stolen`, errno.ErrTableaccessDenied)
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0a'`).Check(testkit.Rows("pair0a"))
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0a_tmp'`).Check(testkit.Rows())
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_vic LIKE 'secret'`).Check(testkit.Rows("secret"))
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'secret_stolen'`).Check(testkit.Rows())

	tk.MustGetErrCode(`RENAME TABLE rename_priv_atk.pair0a TO rename_priv_atk.pair0a_tmp,
		rename_priv_atk.pair0b TO rename_priv_vic.pair0b_tmp`, errno.ErrTableaccessDenied)
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0a'`).Check(testkit.Rows("pair0a"))
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0a_tmp'`).Check(testkit.Rows())
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0b'`).Check(testkit.Rows("pair0b"))
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_vic LIKE 'pair0b_tmp'`).Check(testkit.Rows())

	tk.MustExec(`RENAME TABLE rename_priv_atk.pair0a TO rename_priv_atk.pair0a_tmp,
		rename_priv_atk.pair0b TO rename_priv_atk.pair0b_tmp`)
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0a_tmp'`).Check(testkit.Rows("pair0a_tmp"))
	rootTk.MustQuery(`SHOW TABLES FROM rename_priv_atk LIKE 'pair0b_tmp'`).Check(testkit.Rows("pair0b_tmp"))
}

func TestAnalyzeTable(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	// high privileged user
	tk.MustExec("CREATE USER 'asuper'")
	tk.MustExec("CREATE USER 'anobody'")
	tk.MustExec("GRANT ALL ON *.* TO 'asuper' WITH GRANT OPTION")
	tk.MustExec("CREATE DATABASE atest")
	tk.MustExec("use atest")
	tk.MustExec("CREATE TABLE t1 (a int)")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "asuper", Hostname: "localhost", AuthUsername: "asuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("analyze table mysql.user")
	// low privileged user
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "anobody", Hostname: "localhost", AuthUsername: "anobody", AuthHostname: "%"}, nil, nil, nil))
	err := tk.ExecToErr("analyze table t1")
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.EqualError(t, err, "[planner:1142]INSERT command denied to user 'anobody'@'%' for table 't1'")
	err = tk.ExecToErr("drop stats t1")
	require.EqualError(t, err, "[planner:1142]INSERT command denied to user 'anobody'@'%' for table 't1'")

	err = tk.ExecToErr("select * from t1")
	require.EqualError(t, err, "[planner:1142]SELECT command denied to user 'anobody'@'%' for table 't1'")

	// try again after SELECT privilege granted
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "asuper", Hostname: "localhost", AuthUsername: "asuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("GRANT SELECT ON atest.* TO 'anobody'")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "anobody", Hostname: "localhost", AuthUsername: "anobody", AuthHostname: "%"}, nil, nil, nil))
	err = tk.ExecToErr("analyze table t1")
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	require.EqualError(t, err, "[planner:1142]INSERT command denied to user 'anobody'@'%' for table 't1'")
	err = tk.ExecToErr("drop stats t1")
	require.EqualError(t, err, "[planner:1142]INSERT command denied to user 'anobody'@'%' for table 't1'")
	// Add INSERT privilege and it should work.
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "asuper", Hostname: "localhost", AuthUsername: "asuper", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("GRANT INSERT ON atest.* TO 'anobody'")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "anobody", Hostname: "localhost", AuthUsername: "anobody", AuthHostname: "%"}, nil, nil, nil))
	tk.MustExec("analyze table t1")
	tk.MustExec("drop stats t1")
	// The user has no privileges on the second table.
	err = tk.ExecToErr("drop stats t1, mysql.user")
	require.EqualError(t, err, "[planner:1142]INSERT command denied to user 'anobody'@'%' for table 'user'")
}

func TestSystemSchema(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	// This test tests no privilege check for INFORMATION_SCHEMA database.
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'u1'@'localhost';`)
	tk.MustExec(`GRANT SELECT ON *.* TO 'u1'@'localhost';`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`select * from information_schema.tables`)
	tk.MustExec(`select * from information_schema.key_column_usage`)
	err := tk.ExecToErr("create table information_schema.t(a int)")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "denied to user"))
	err = tk.ExecToErr("drop table information_schema.tables")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "denied to user"))
	// In this branch, the UPDATE on a memory table fails in plan building (no handle column) before
	// the privilege check, so the error is ErrPrivilegeCheckFail rather than ErrColumnaccessDenied.
	err = tk.ExecToErr("update information_schema.tables set table_name = 'tst' where table_name = 'mysql'")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrPrivilegeCheckFail))

	// Test metric_schema.
	tk.MustExec(`select * from metrics_schema.tidb_query_duration`)
	err = tk.ExecToErr("drop table metrics_schema.tidb_query_duration")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	// In this branch, the UPDATE on a memory table fails in plan building (no handle column) before
	// the privilege check, so the error is ErrPrivilegeCheckFail rather than ErrColumnaccessDenied.
	err = tk.ExecToErr("update metrics_schema.tidb_query_duration set instance = 'tst'")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrPrivilegeCheckFail))
	err = tk.ExecToErr("delete from metrics_schema.tidb_query_duration")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	err = tk.ExecToErr("create table metric_schema.t(a int)")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))

	tk.MustGetErrCode("create table metrics_schema.t (id int);", errno.ErrTableaccessDenied)
	tk.MustGetErrCode("create table performance_schema.t (id int);", errno.ErrTableaccessDenied)
}

func TestPerformanceSchema(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	// This test tests no privilege check for INFORMATION_SCHEMA database.
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'u1'@'localhost';`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost"}, nil, nil, nil))
	tk.MustGetErrCode(`select * from performance_schema.events_statements_summary_by_digest where schema_name = 'tst'`, errno.ErrColumnaccessDenied)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`GRANT SELECT ON *.* TO 'u1'@'localhost';`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec("select * from performance_schema.events_statements_summary_by_digest where schema_name = 'tst'")
	tk.MustExec(`select * from performance_schema.events_statements_summary_by_digest`)
	err := tk.ExecToErr("drop table performance_schema.events_statements_summary_by_digest")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	// In this branch, the UPDATE on a memory table fails in plan building (no handle column) before
	// the privilege check, so the error is ErrPrivilegeCheckFail rather than ErrColumnaccessDenied.
	err = tk.ExecToErr("update performance_schema.events_statements_summary_by_digest set schema_name = 'tst'")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrPrivilegeCheckFail))
	err = tk.ExecToErr("delete from performance_schema.events_statements_summary_by_digest")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
	err = tk.ExecToErr("create table performance_schema.t(a int)")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
}

func TestMetricsSchema(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER nobody, msprocess, msselect")
	tk.MustExec("GRANT Process ON *.* TO msprocess")
	tk.MustExec("GRANT SELECT ON metrics_schema.* TO msselect")

	tests := []struct {
		stmt     string
		user     string
		checkErr func(err error)
	}{
		{
			"SHOW CREATE DATABASE metrics_schema",
			"nobody",
			func(err error) {
				require.Error(t, err)
				require.True(t, terror.ErrorEqual(err, exeerrors.ErrDBaccessDenied))
			},
		},
		{
			"SHOW CREATE DATABASE metrics_schema",
			"msprocess",
			func(err error) {
				require.NoError(t, err)
			},
		},
		{
			"SHOW CREATE DATABASE metrics_schema",
			"msselect",
			func(err error) {
				require.NoError(t, err)
			},
		},
		{
			"SELECT * FROM metrics_schema.up",
			"nobody",
			func(err error) {
				require.Error(t, err)
				require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
			},
		},
		{
			"SELECT * FROM metrics_schema.up",
			"msprocess",
			func(err error) {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "pd unavailable"))
			},
		},
		{
			"SELECT * FROM metrics_schema.up",
			"msselect",
			func(err error) {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "pd unavailable"))
			},
		},
		{
			"SELECT * FROM information_schema.metrics_summary",
			"nobody",
			func(err error) {
				require.Error(t, err)
				require.True(t, terror.ErrorEqual(err, plannererrors.ErrSpecificAccessDenied))
			},
		},
		{
			"SELECT * FROM information_schema.metrics_summary",
			"msprocess",
			func(err error) {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "pd unavailable"))
			},
		},
		{
			"SELECT * FROM information_schema.metrics_summary_by_label",
			"nobody",
			func(err error) {
				require.Error(t, err)
				require.True(t, terror.ErrorEqual(err, plannererrors.ErrSpecificAccessDenied))
			},
		},
		{
			"SELECT * FROM information_schema.metrics_summary_by_label",
			"msprocess",
			func(err error) {
				require.Error(t, err)
				require.True(t, strings.Contains(err.Error(), "pd unavailable"))
			},
		},
	}

	for _, test := range tests {
		tk.Session().Auth(&auth.UserIdentity{
			Username: test.user,
			Hostname: "localhost",
		}, nil, nil, nil)

		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
		rs, err := tk.Session().ExecuteInternal(ctx, test.stmt)
		if err == nil {
			_, err = session.GetRows4Test(context.Background(), tk.Session(), rs)
		}
		if rs != nil {
			require.NoError(t, rs.Close())
		}
		test.checkErr(err)
	}
}

func TestAdminCommand(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`CREATE USER 'test_admin'@'localhost';`)
	tk.MustExec(`CREATE TABLE t(a int)`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_admin", Hostname: "localhost"}, nil, nil, nil))
	err := tk.ExecToErr("ADMIN SHOW DDL JOBS")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrPrivilegeCheckFail))
	err = tk.ExecToErr("ADMIN CHECK TABLE t")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrPrivilegeCheckFail))

	reloadStmts := []string{
		"ADMIN FLUSH BINDINGS",
		"ADMIN RELOAD BINDINGS",
		"ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST",
		"ADMIN RELOAD OPT_RULE_BLACKLIST",
		"ADMIN FLUSH INSTANCE PLAN_CACHE",
	}
	for _, sql := range reloadStmts {
		require.ErrorIs(t, tk.ExecToErr(sql), plannererrors.ErrSpecificAccessDenied, sql)
	}
	// Do not run it with the privilege, because it waits 40 seconds for TiDB nodes that do not exist.
	require.ErrorIs(t, tk.ExecToErr("ADMIN RELOAD CLUSTER BINDINGS"), plannererrors.ErrSpecificAccessDenied)

	pluginStmts := []string{
		"ADMIN PLUGINS ENABLE audit",
		"ADMIN PLUGINS DISABLE audit",
	}
	for _, sql := range pluginStmts {
		require.ErrorIs(t, tk.ExecToErr(sql), plannererrors.ErrPrivilegeCheckFail, sql)
	}

	// It clears only the plan cache of the own session.
	tk.MustExec("ADMIN FLUSH SESSION PLAN_CACHE")

	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	root.MustExec("ADMIN SHOW DDL JOBS")
	for _, sql := range pluginStmts {
		// The test loads no plugin, so this error shows that the privilege check passed.
		require.ErrorContains(t, root.ExecToErr(sql), "plugin 'audit' not found", sql)
	}
	for _, priv := range []string{"RELOAD", "SUPER"} {
		root.MustExec("GRANT " + priv + " ON *.* TO 'test_admin'@'localhost'")
		for _, sql := range reloadStmts {
			tk.MustExec(sql)
		}
		root.MustExec("REVOKE " + priv + " ON *.* FROM 'test_admin'@'localhost'")
	}
}

func TestLoadDataPrivilege(t *testing.T) {
	// Create file.
	path := "/tmp/load_data_priv.csv"
	fp, err := os.Create(path)
	require.NoError(t, err)
	require.NotNil(t, fp)
	defer func() {
		require.NoError(t, fp.Close())
		require.NoError(t, os.Remove(path))
	}()
	_, err = fp.WriteString("1\n")
	require.NoError(t, err)

	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`CREATE USER 'test_load'@'localhost';`)
	tk.MustExec(`CREATE TABLE t_load(a int)`)

	tk.MustExec(`GRANT SELECT on *.* to 'test_load'@'localhost'`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_load", Hostname: "localhost"}, nil, nil, nil))
	err = tk.ExecToErr("LOAD DATA LOCAL INFILE '/tmp/load_data_priv.csv' INTO TABLE t_load")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`GRANT INSERT on *.* to 'test_load'@'localhost'`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_load", Hostname: "localhost"}, nil, nil, nil))
	err = tk.ExecToErr("LOAD DATA LOCAL INFILE '/tmp/load_data_priv.csv' INTO TABLE t_load")
	require.ErrorContains(t, err, "reader is nil")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`GRANT INSERT on *.* to 'test_load'@'localhost'`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_load", Hostname: "localhost"}, nil, nil, nil))
	err = tk.ExecToErr("LOAD DATA LOCAL INFILE '/tmp/load_data_priv.csv' REPLACE INTO TABLE t_load")
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied))
}

func TestLoadDataColumnPrivilege(t *testing.T) {
	// Create file.
	path := filepath.Join(t.TempDir(), "load_data_priv.csv")
	fp, err := os.Create(path)
	require.NoError(t, err)
	require.NotNil(t, fp)
	defer func() {
		require.NoError(t, fp.Close())
		require.NoError(t, os.Remove(path))
	}()
	_, err = fp.WriteString("1,2,3\n")
	require.NoError(t, err)

	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	tk.MustExec(`CREATE USER 'test_load'@'localhost';`)
	tk.MustExec(`GRANT SELECT on *.* to 'test_load'@'localhost'`)
	tk.MustExec(`CREATE TABLE t_load(a int, b int, c int)`)
	tk1 := testkit.NewTestKit(t, store)
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{Username: "test_load", Hostname: "localhost"}, nil, nil, nil))
	tk1.MustExec("use test")

	var reader io.ReadCloser = mydump.NewStringReader("1")
	var readerBuilder = executor.LoadDataReaderBuilder{
		Build: func(_ string) (r io.ReadCloser, err error) {
			return reader, nil
		},
		Wg: &sync.WaitGroup{},
	}

	tk1.Session().(sessionctx.Context).SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)
	tk1.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(a)", path), mysql.ErrColumnaccessDenied)
	tk.MustExec(`GRANT INSERT(a) on test.t_load to 'test_load'@'localhost'`)
	tk1.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(a)", path))

	tk1.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(a, @var) set b = @var + 1", path), mysql.ErrColumnaccessDenied)
	tk.MustExec(`GRANT INSERT(b) on test.t_load to 'test_load'@'localhost'`)
	tk1.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(a, @var) set b = @var + 1", path))

	// An input list of only user variables requires INSERT on the assigned
	// columns, or on all columns if nothing is assigned.
	tk1.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(@v) SET a = @v", path))
	tk1.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(@v)", path), mysql.ErrTableaccessDenied)

	tk1.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load", path), mysql.ErrTableaccessDenied)
	tk.MustExec(`GRANT INSERT(c) on test.t_load to 'test_load'@'localhost'`)
	tk1.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load", path))

	tk1.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' REPLACE INTO TABLE t_load", path), mysql.ErrTableaccessDenied)
	tk.MustExec(`GRANT DELETE on *.* to 'test_load'@'localhost'`)
	tk1.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' REPLACE INTO TABLE t_load", path))

	// A subquery in a SET expression reads another table.
	tk.MustExec(`CREATE USER 'test_load2'@'localhost'`)
	tk.MustExec(`CREATE TABLE t_private(secret int)`)
	tk.MustExec(`INSERT INTO t_private VALUES (42)`)
	tk.MustExec(`GRANT INSERT(a), SELECT(a) ON test.t_load TO 'test_load2'@'localhost'`)
	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "test_load2", Hostname: "localhost"}, nil, nil, nil))
	tk2.MustExec("use test")
	tk2.Session().(sessionctx.Context).SetValue(executor.LoadDataReaderBuilderKey, readerBuilder)
	tk2.MustGetErrCode(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(@v) SET a = (SELECT secret FROM t_private LIMIT 1)", path), mysql.ErrColumnaccessDenied)
	tk2.MustExec(fmt.Sprintf("LOAD DATA LOCAL INFILE '%s' INTO TABLE t_load(@v) SET a = (SELECT a FROM t_load LIMIT 1)", path))
}

func TestAuthHost(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	tk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'test_auth_host'@'%';`)
	rootTk.MustExec(`GRANT ALL ON *.* TO 'test_auth_host'@'%' WITH GRANT OPTION;`)

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_auth_host", Hostname: "192.168.0.10"}, nil, nil, nil))
	tk.MustExec("CREATE USER 'test_auth_host'@'192.168.%';")
	tk.MustExec("GRANT SELECT ON *.* TO 'test_auth_host'@'192.168.%';")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "test_auth_host", Hostname: "192.168.0.10"}, nil, nil, nil))
	err := tk.ExecToErr("create user test_auth_host_a")
	require.Error(t, err)

	rootTk.MustExec("DROP USER 'test_auth_host'@'192.168.%';")
	rootTk.MustExec("DROP USER 'test_auth_host'@'%';")
}

func TestDefaultRoles(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'testdefault'@'localhost';`)
	rootTk.MustExec(`CREATE ROLE 'testdefault_r1'@'localhost', 'testdefault_r2'@'localhost';`)
	rootTk.MustExec(`GRANT 'testdefault_r1'@'localhost', 'testdefault_r2'@'localhost' TO 'testdefault'@'localhost';`)

	tk := testkit.NewTestKit(t, store)
	pc := privilege.GetPrivilegeManager(tk.Session())

	ret := pc.GetDefaultRoles(context.Background(), "testdefault", "localhost")
	require.Len(t, ret, 0)

	rootTk.MustExec(`SET DEFAULT ROLE ALL TO 'testdefault'@'localhost';`)
	ret = pc.GetDefaultRoles(context.Background(), "testdefault", "localhost")
	require.Len(t, ret, 2)

	rootTk.MustExec(`SET DEFAULT ROLE NONE TO 'testdefault'@'localhost';`)
	ret = pc.GetDefaultRoles(context.Background(), "testdefault", "localhost")
	require.Len(t, ret, 0)
}

func TestUserTableConsistency(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewAsyncTestKit(t, store)
	ctx := tk.OpenSession(context.Background(), "test")
	tk.MustExec(ctx, "create user superadmin")
	tk.MustExec(ctx, "grant all privileges on *.* to 'superadmin'")

	// GrantPriv is not in AllGlobalPrivs any more, see pingcap/parser#581
	require.Equal(t, len(mysql.Priv2UserCol), len(mysql.AllGlobalPrivs)+1)

	var buf bytes.Buffer
	var res bytes.Buffer
	buf.WriteString("select ")
	i := 0
	for _, priv := range mysql.AllGlobalPrivs {
		if i != 0 {
			buf.WriteString(", ")
			res.WriteString(" ")
		}
		buf.WriteString(mysql.Priv2UserCol[priv])
		res.WriteString("Y")
		i++
	}
	buf.WriteString(" from mysql.user where user = 'superadmin'")
	tk.MustQuery(ctx, buf.String()).Check(testkit.Rows(res.String()))
}

func TestDynamicPrivs(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("CREATE USER notsuper")
	rootTk.MustExec("CREATE USER otheruser")
	rootTk.MustExec("CREATE ROLE anyrolename")

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "notsuper", Hostname: "%"}, nil, nil, nil))

	// test SYSTEM_VARIABLES_ADMIN
	err := tk.ExecToErr("SET GLOBAL wait_timeout = 86400")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_admin ON *.* TO notsuper")
	tk.MustExec("SET GLOBAL wait_timeout = 86400")

	// test ROLE_ADMIN
	err = tk.ExecToErr("GRANT anyrolename TO otheruser")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or ROLE_ADMIN privilege(s) for this operation")
	rootTk.MustExec("GRANT ROLE_ADMIN ON *.* TO notsuper")
	tk.MustExec("GRANT anyrolename TO otheruser")

	// revoke SYSTEM_VARIABLES_ADMIN, confirm it is dropped
	rootTk.MustExec("REVOKE SYSTEM_VARIABLES_AdmIn ON *.* FROM notsuper")
	err = tk.ExecToErr("SET GLOBAL wait_timeout = 86000")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation")

	// grant super, confirm that it is also a substitute for SYSTEM_VARIABLES_ADMIN
	rootTk.MustExec("GRANT SUPER ON *.* TO notsuper")
	tk.MustExec("SET GLOBAL wait_timeout = 86400")

	// revoke SUPER, assign SYSTEM_VARIABLES_ADMIN to anyrolename.
	// confirm that a dynamic privilege can be inherited from a role.
	rootTk.MustExec("REVOKE SUPER ON *.* FROM notsuper")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_AdmIn ON *.* TO anyrolename")
	rootTk.MustExec("GRANT anyrolename TO notsuper")

	// It's not a default role, this should initially fail:
	err = tk.ExecToErr("SET GLOBAL wait_timeout = 86400")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation")
	tk.MustExec("SET ROLE anyrolename")
	tk.MustExec("SET GLOBAL wait_timeout = 87000")
}

func TestDynamicGrantOption(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("CREATE USER varuser1")
	rootTk.MustExec("CREATE USER varuser2")
	rootTk.MustExec("CREATE USER varuser3")

	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO varuser1")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO varuser2 WITH GRANT OPTION")

	tk1 := testkit.NewTestKit(t, store)
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{Username: "varuser1", Hostname: "%"}, nil, nil, nil))
	err := tk1.ExecToErr("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO varuser3")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the GRANT OPTION privilege(s) for this operation")

	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "varuser2", Hostname: "%"}, nil, nil, nil))
	tk2.MustExec("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO varuser3")
}

func TestSecurityEnhancedModeRestrictedTables(t *testing.T) {
	testSecurityEnhancedModeRestrictedTables(t, sem.V1)
	testSecurityEnhancedModeRestrictedTables(t, sem.V2)
}

func testSecurityEnhancedModeRestrictedTables(t *testing.T, semVer string) {
	store := createStoreAndPrepareDB(t)

	// This provides an integration test of the tests in util/security/security_test.go
	cloudAdminTK := testkit.NewTestKit(t, store)
	cloudAdminTK.MustExec("CREATE USER cloudadmin")
	cloudAdminTK.MustExec("GRANT RESTRICTED_TABLES_ADMIN, SELECT ON *.* to cloudadmin")
	cloudAdminTK.MustExec("GRANT CREATE ON mysql.* to cloudadmin")
	cloudAdminTK.MustExec("CREATE USER uroot")
	cloudAdminTK.MustExec("GRANT ALL ON *.* to uroot WITH GRANT OPTION") // A "MySQL" all powerful user.
	require.NoError(t, cloudAdminTK.Session().Auth(&auth.UserIdentity{Username: "cloudadmin", Hostname: "%"}, nil, nil, nil))
	urootTk := testkit.NewTestKit(t, store)
	require.NoError(t, urootTk.Session().Auth(&auth.UserIdentity{Username: "uroot", Hostname: "%"}, nil, nil, nil))
	// Column privileges granted before SEM is enabled.
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("CREATE USER colpriv")
	rootTk.MustExec("CREATE TABLE test.semcol (a int, b int)")
	rootTk.MustExec("GRANT SELECT(VARIABLE_NAME), UPDATE(VARIABLE_VALUE) ON mysql.tidb TO colpriv")
	rootTk.MustExec("GRANT SELECT(Host), UPDATE(Host) ON mysql.user TO colpriv")
	rootTk.MustExec("GRANT SELECT(a), UPDATE(a) ON test.semcol TO colpriv")
	colPrivTk := testkit.NewTestKit(t, store)
	require.NoError(t, colPrivTk.Session().Auth(&auth.UserIdentity{Username: "colpriv", Hostname: "%"}, nil, nil, nil))

	defer sem.SwitchToSEMForTest(t, semVer)()

	// SEM restrictions take precedence over column privileges: hidden tables
	// cannot be read and system tables cannot be written.
	colPrivTk.MustGetErrCode("SELECT VARIABLE_NAME FROM mysql.tidb", errno.ErrColumnaccessDenied)
	colPrivTk.MustGetErrCode("SELECT COUNT(*) FROM mysql.tidb", errno.ErrTableaccessDenied)
	colPrivTk.MustGetErrCode("SELECT 1 FROM mysql.tidb", errno.ErrTableaccessDenied)
	colPrivTk.MustGetErrCode("UPDATE mysql.tidb SET VARIABLE_VALUE = '' WHERE 0", errno.ErrColumnaccessDenied)
	require.ErrorContains(t, colPrivTk.QueryToErr("SHOW COLUMNS FROM mysql.tidb"), "SELECT command denied to user 'colpriv'@'%' for table 'tidb'")
	colPrivTk.MustQuery("SELECT Host FROM mysql.user WHERE 0").Check(testkit.Rows())
	colPrivTk.MustGetErrCode("UPDATE mysql.user SET Host = Host WHERE 0", errno.ErrColumnaccessDenied)
	// Column privileges on user tables work as without SEM.
	colPrivTk.MustExec("SELECT a FROM test.semcol")
	colPrivTk.MustExec("SELECT COUNT(*) FROM test.semcol")
	colPrivTk.MustExec("UPDATE test.semcol SET a = a + 1")
	colPrivTk.MustGetErrCode("SELECT b FROM test.semcol", errno.ErrColumnaccessDenied)
	colPrivTk.MustGetErrCode("UPDATE test.semcol SET b = 1", errno.ErrColumnaccessDenied)

	err := urootTk.ExecToErr("use metrics_schema")
	require.EqualError(t, err, "[executor:1044]Access denied for user 'uroot'@'%' to database 'metrics_schema'")

	err = urootTk.ExecToErr("SELECT * FROM metrics_schema.uptime")
	require.EqualError(t, err, "[planner:1142]SELECT command denied to user 'uroot'@'%' for table 'uptime'")

	err = urootTk.ExecToErr("CREATE TABLE mysql.abcd (a int)")
	require.EqualError(t, err, "[planner:1142]CREATE command denied to user 'uroot'@'%' for table 'abcd'")

	cloudAdminTK.MustExec("USE metrics_schema")
	cloudAdminTK.MustExec("SELECT * FROM metrics_schema.uptime")
	cloudAdminTK.MustExec("CREATE TABLE mysql.abcd (a int)")
}

func TestSecurityEnhancedModeInfoschema(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("CREATE USER uroot1, uroot2, uroot3")
	tk.MustExec("GRANT SUPER ON *.* to uroot1 WITH GRANT OPTION") // super not process
	tk.MustExec("GRANT SUPER, PROCESS, RESTRICTED_TABLES_ADMIN ON *.* to uroot2 WITH GRANT OPTION")
	tk.MustExec(`INSERT INTO mysql.analyze_jobs (table_schema, table_name, job_info, state, instance)
		VALUES ('test', 't', 'analyze table', 'finished', '10.0.0.1:4000')`)
	tk.Session().Auth(&auth.UserIdentity{
		Username: "uroot1",
		Hostname: "localhost",
	}, nil, nil, nil)
	checkAnalyzeInstance := func(expected string) {
		tk.MustQuery(`SELECT instance FROM information_schema.analyze_status WHERE table_name = 't'`).Check(testkit.Rows(expected))
		rows := tk.MustQuery(`SHOW ANALYZE STATUS WHERE table_name = 't'`).Rows()
		require.Len(t, rows, 1)
		require.Equal(t, expected, rows[0][9])
	}
	checkAnalyzeInstance("10.0.0.1:4000")

	semv1.Enable()
	defer semv1.Disable()

	// Even though we have super, we still can't read protected information from tidb_servers_info, cluster_* tables
	tk.MustQuery(`SELECT COUNT(*) FROM information_schema.tidb_servers_info WHERE ip IS NOT NULL`).Check(testkit.Rows("0"))
	checkAnalyzeInstance("<nil>")
	err := tk.QueryToErr(`SELECT COUNT(*) FROM information_schema.cluster_info WHERE status_address IS NOT NULL`)
	require.Error(t, err)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")

	// That is unless we have the RESTRICTED_TABLES_ADMIN privilege
	tk.Session().Auth(&auth.UserIdentity{
		Username: "uroot2",
		Hostname: "localhost",
	}, nil, nil, nil)

	// flip from is NOT NULL etc
	tk.MustQuery(`SELECT COUNT(*) FROM information_schema.tidb_servers_info WHERE ip IS NULL`).Check(testkit.Rows("0"))
	tk.MustQuery(`SELECT COUNT(*) FROM information_schema.cluster_info WHERE status_address IS NULL`).Check(testkit.Rows("0"))
	checkAnalyzeInstance("10.0.0.1:4000")
}

func TestSecurityEnhancedLocalBackupRestore(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER backuprestore")
	tk.MustExec("GRANT BACKUP_ADMIN,RESTORE_ADMIN ON *.* to backuprestore")
	tk.Session().Auth(&auth.UserIdentity{
		Username: "backuprestore",
		Hostname: "localhost",
	}, nil, nil, nil)

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	// Prior to SEM nolocal has permission, the error should be because backup requires tikv
	_, err := tk.Session().ExecuteInternal(ctx, "BACKUP DATABASE * TO 'Local:///tmp/test';")
	require.EqualError(t, err, "BACKUP requires tikv store, not unistore")

	_, err = tk.Session().ExecuteInternal(ctx, "RESTORE DATABASE * FROM 'LOCAl:///tmp/test';")
	require.EqualError(t, err, "RESTORE requires tikv store, not unistore")

	semv1.Enable()
	defer semv1.Disable()

	// With SEM enabled nolocal does not have permission, but yeslocal does.
	_, err = tk.Session().ExecuteInternal(ctx, "BACKUP DATABASE * TO 'local:///tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'local storage' is not supported when security enhanced mode is enabled")

	_, err = tk.Session().ExecuteInternal(ctx, "BACKUP DATABASE * TO 'file:///tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'local storage' is not supported when security enhanced mode is enabled")

	_, err = tk.Session().ExecuteInternal(ctx, "BACKUP DATABASE * TO '/tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'local storage' is not supported when security enhanced mode is enabled")

	_, err = tk.Session().ExecuteInternal(ctx, "RESTORE DATABASE * FROM 'LOCAl:///tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'local storage' is not supported when security enhanced mode is enabled")

	_, err = tk.Session().ExecuteInternal(ctx, "BACKUP DATABASE * TO 'hdfs:///tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'hdfs storage' is not supported when security enhanced mode is enabled")

	_, err = tk.Session().ExecuteInternal(ctx, "RESTORE DATABASE * FROM 'HDFS:///tmp/test';")
	require.EqualError(t, err, "[planner:8132]Feature 'hdfs storage' is not supported when security enhanced mode is enabled")
}

func TestSecurityEnhancedModeSysVars(t *testing.T) {
	testSecurityEnhancedModeSysVars(t, sem.V1)
	testSecurityEnhancedModeSysVars(t, sem.V2)
}

func testSecurityEnhancedModeSysVars(t *testing.T, semVer string) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER svroot1, svroot2")
	tk.MustExec("GRANT SUPER ON *.* to svroot1 WITH GRANT OPTION")
	tk.MustExec("GRANT SELECT ON performance_schema.* to svroot1")
	tk.MustExec("GRANT SUPER, RESTRICTED_VARIABLES_ADMIN ON *.* to svroot2")
	tk.MustExec("GRANT SELECT ON performance_schema.* to svroot2")

	cleanup := sem.SwitchToSEMForTest(t, semVer)
	defer cleanup()

	// svroot1 has SUPER but in SEM will be restricted
	tk.Session().Auth(&auth.UserIdentity{
		Username:     "svroot1",
		Hostname:     "localhost",
		AuthUsername: "uroot",
		AuthHostname: "%",
	}, nil, nil, nil)

	tk.MustQuery(`SHOW VARIABLES LIKE 'tidb_force_priority'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.variables_info WHERE variable_name = 'tidb_force_priority'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM performance_schema.session_variables WHERE variable_name = 'tidb_force_priority'`).Check(testkit.Rows())
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_enable_telemetry'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.variables_info WHERE variable_name = 'tidb_enable_telemetry'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM performance_schema.session_variables WHERE variable_name = 'tidb_enable_telemetry'`).Check(testkit.Rows())
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_top_sql_max_time_series_count'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.variables_info WHERE variable_name = 'tidb_top_sql_max_time_series_count'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM performance_schema.session_variables WHERE variable_name = 'tidb_top_sql_max_time_series_count'`).Check(testkit.Rows())
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_top_sql_max_meta_count'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.variables_info WHERE variable_name = 'tidb_top_sql_max_meta_count'`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM performance_schema.session_variables WHERE variable_name = 'tidb_top_sql_max_meta_count'`).Check(testkit.Rows())
	tk.MustGetErrCode(`select * from performance_schema.pd_profile_allocs`, errno.ErrTableaccessDenied)
	tk.MustGetErrCode(`select count(*) from performance_schema.pd_profile_allocs`, errno.ErrTableaccessDenied)

	_, err := tk.Exec("SET @@global.tidb_force_priority = 'NO_PRIORITY'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SET GLOBAL tidb_enable_telemetry = OFF")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SET GLOBAL tidb_top_sql_max_time_series_count = 100")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SET GLOBAL tidb_cloud_storage_allowed_endpoints = '*'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_cloud_storage_allowed_endpoints'`).Check(testkit.Rows())
	_, err = tk.Exec("SELECT @@global.tidb_cloud_storage_allowed_endpoints")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")

	_, err = tk.Exec("SELECT @@global.tidb_force_priority")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SELECT @@global.tidb_enable_telemetry")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SELECT @@global.tidb_top_sql_max_time_series_count")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")

	tk.Session().Auth(&auth.UserIdentity{
		Username:     "svroot2",
		Hostname:     "localhost",
		AuthUsername: "uroot",
		AuthHostname: "%",
	}, nil, nil, nil)

	tk.MustQuery(`SHOW VARIABLES LIKE 'tidb_force_priority'`).Check(testkit.Rows("tidb_force_priority NO_PRIORITY"))
	tk.MustQuery(`SELECT COUNT(*) FROM information_schema.variables_info WHERE variable_name = 'tidb_top_sql_max_meta_count'`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT COUNT(*) FROM performance_schema.session_variables WHERE variable_name = 'tidb_top_sql_max_meta_count'`).Check(testkit.Rows("1"))
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_enable_telemetry'`).Check(testkit.Rows("tidb_enable_telemetry ON"))
	tk.MustQuery(`SELECT COUNT(*) FROM information_schema.variables_info WHERE variable_name = 'tidb_enable_telemetry'`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT COUNT(*) FROM performance_schema.session_variables WHERE variable_name = 'tidb_enable_telemetry'`).Check(testkit.Rows("1"))

	// should not actually make any change.
	tk.MustExec("SET @@global.tidb_force_priority = 'NO_PRIORITY'")
	tk.MustExec("SET GLOBAL tidb_enable_telemetry = ON")
	tk.MustExec("SET GLOBAL tidb_cloud_storage_allowed_endpoints = '*.example.com'")
	tk.MustQuery("SELECT @@global.tidb_cloud_storage_allowed_endpoints").Check(testkit.Rows("*.example.com"))

	tk.MustQuery(`SELECT @@global.tidb_force_priority`).Check(testkit.Rows("NO_PRIORITY"))
	tk.MustQuery(`SELECT @@global.tidb_enable_telemetry`).Check(testkit.Rows("1"))

	tk.MustQuery(`SELECT @@hostname`).Check(testkit.Rows(vardef.DefHostname))
	cleanup()
	if hostname, err := os.Hostname(); err == nil {
		tk.MustQuery(`SELECT @@hostname`).Check(testkit.Rows(hostname))
	}
}

func TestColumnarStorageEnabledSEMV2(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER tenant, cloudadmin")
	tk.MustExec("GRANT SUPER ON *.* TO tenant")
	tk.MustExec("GRANT SUPER, RESTRICTED_VARIABLES_ADMIN ON *.* TO cloudadmin")

	origVer := mysql.TiDBReleaseVersion
	mysql.TiDBReleaseVersion = "v9.0.0"
	t.Cleanup(func() {
		mysql.TiDBReleaseVersion = origVer
		semv2.Disable()
	})

	require.NoError(t, semv2.EnableBy(&semv2.Config{
		Version:     "1.0",
		TiDBVersion: "v8.4.0",
		RestrictedVariables: []semv2.VariableRestriction{
			{Name: vardef.TiDBColumnarStorageEnabled, Readonly: true, Hidden: true},
		},
	}))

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username:     "tenant",
		Hostname:     "localhost",
		AuthUsername: "tenant",
		AuthHostname: "%",
	}, nil, nil, nil))
	tk.MustQuery(`SHOW GLOBAL VARIABLES LIKE 'tidb_columnar_storage_enabled'`).Check(testkit.Rows())
	_, err := tk.Exec("SET GLOBAL tidb_columnar_storage_enabled = 'OFF'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")
	_, err = tk.Exec("SELECT @@GLOBAL.tidb_columnar_storage_enabled")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username:     "cloudadmin",
		Hostname:     "localhost",
		AuthUsername: "cloudadmin",
		AuthHostname: "%",
	}, nil, nil, nil))
	tk.MustExec("SET GLOBAL tidb_columnar_storage_enabled = 'OFF'")
	tk.MustQuery("SELECT @@GLOBAL.tidb_columnar_storage_enabled").Check(testkit.Rows("0"))
	tk.MustExec("SET GLOBAL tidb_columnar_storage_enabled = 'ON'")
	tk.MustQuery("SELECT @@GLOBAL.tidb_columnar_storage_enabled").Check(testkit.Rows("1"))
}

// TestViewDefiner tests that default roles are correctly applied in the algorithm definer
// See: https://github.com/pingcap/tidb/issues/24414
func TestViewDefiner(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE DATABASE issue24414")
	tk.MustExec("USE issue24414")
	tk.MustExec(`create table table1(
		col1 int,
		col2 int,
		col3 int
		)`)
	tk.MustExec(`insert into table1 values (1,1,1),(2,2,2)`)
	tk.MustExec(`CREATE ROLE 'ACL-mobius-admin'`)
	tk.MustExec(`CREATE USER 'mobius-admin'`)
	tk.MustExec(`CREATE USER 'mobius-admin-no-role'`)
	tk.MustExec(`GRANT Select,Insert,Update,Delete,Create,Drop,Alter,Index,Create View,Show View ON issue24414.* TO 'ACL-mobius-admin'@'%'`)
	tk.MustExec(`GRANT Select,Insert,Update,Delete,Create,Drop,Alter,Index,Create View,Show View ON issue24414.* TO 'mobius-admin-no-role'@'%'`)
	tk.MustExec(`GRANT 'ACL-mobius-admin'@'%' to 'mobius-admin'@'%'`)
	tk.MustExec(`SET DEFAULT ROLE ALL TO 'mobius-admin'`)
	// create tables
	tk.MustExec(`CREATE ALGORITHM = UNDEFINED DEFINER = 'mobius-admin'@'127.0.0.1' SQL SECURITY DEFINER VIEW test_view (col1 , col2 , col3) AS SELECT * from table1`)
	tk.MustExec(`CREATE ALGORITHM = UNDEFINED DEFINER = 'mobius-admin-no-role'@'127.0.0.1' SQL SECURITY DEFINER VIEW test_view2 (col1 , col2 , col3) AS SELECT * from table1`)

	// all examples should work
	tk.MustExec("select * from test_view")
	tk.MustExec("select * from test_view2")
}

func TestSecurityEnhancedModeRestrictedUsers(t *testing.T) {
	testSecurityEnhancedModeRestrictedUsers(t, sem.V1)
	testSecurityEnhancedModeRestrictedUsers(t, sem.V2)
}

func testSecurityEnhancedModeRestrictedUsers(t *testing.T, semVer string) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER ruroot1, ruroot2, ruroot3")
	tk.MustExec("CREATE ROLE notimportant")
	tk.MustExec("GRANT SUPER, CREATE USER ON *.* to ruroot1 WITH GRANT OPTION")
	tk.MustExec("GRANT SUPER, RESTRICTED_USER_ADMIN,  CREATE USER  ON *.* to ruroot2 WITH GRANT OPTION")
	tk.MustExec("GRANT RESTRICTED_USER_ADMIN ON *.* to ruroot3")
	tk.MustExec("GRANT notimportant TO ruroot2, ruroot3")

	defer sem.SwitchToSEMForTest(t, semVer)()

	stmts := []string{
		"SET PASSWORD for ruroot3 = 'newpassword'",
		"REVOKE notimportant FROM ruroot3",
		"REVOKE SUPER ON *.* FROM ruroot3",
		"DROP USER ruroot3",
	}

	// ruroot1 has SUPER but in SEM will be restricted
	tk.Session().Auth(&auth.UserIdentity{
		Username:     "ruroot1",
		Hostname:     "localhost",
		AuthUsername: "uroot",
		AuthHostname: "%",
	}, nil, nil, nil)

	for _, stmt := range stmts {
		_, err := tk.Exec(stmt)
		require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	}

	// Switch to ruroot2, it should be permitted
	tk.Session().Auth(&auth.UserIdentity{
		Username:     "ruroot2",
		Hostname:     "localhost",
		AuthUsername: "uroot",
		AuthHostname: "%",
	}, nil, nil, nil)

	for _, stmt := range stmts {
		tk.MustExec(stmt)
	}
}

func TestDynamicPrivsRegistration(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	pm := privilege.GetPrivilegeManager(tk.Session())

	count := len(privileges.GetDynamicPrivileges())

	require.False(t, pm.IsDynamicPrivilege("ACDC_ADMIN"))
	require.Nil(t, privileges.RegisterDynamicPrivilege("ACDC_ADMIN"))
	require.True(t, pm.IsDynamicPrivilege("ACDC_ADMIN"))
	require.Len(t, privileges.GetDynamicPrivileges(), count+1)

	require.False(t, pm.IsDynamicPrivilege("iAmdynamIC"))
	require.Nil(t, privileges.RegisterDynamicPrivilege("IAMdynamic"))
	require.True(t, pm.IsDynamicPrivilege("IAMdyNAMIC"))
	require.Len(t, privileges.GetDynamicPrivileges(), count+2)

	require.Equal(t, "privilege name is longer than 32 characters", privileges.RegisterDynamicPrivilege("THIS_PRIVILEGE_NAME_IS_TOO_LONG_THE_MAX_IS_32_CHARS").Error())
	require.False(t, pm.IsDynamicPrivilege("THIS_PRIVILEGE_NAME_IS_TOO_LONG_THE_MAX_IS_32_CHARS"))

	tk = testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER privassigntest")

	// Check that all privileges registered are assignable to users,
	// including the recently registered ACDC_ADMIN
	for _, priv := range privileges.GetDynamicPrivileges() {
		sqlGrant, err := sqlescape.EscapeSQL("GRANT %n ON *.* TO privassigntest", priv)
		require.NoError(t, err)
		tk.MustExec(sqlGrant)
	}
	// Check that all privileges registered are revokable
	for _, priv := range privileges.GetDynamicPrivileges() {
		sqlGrant, err := sqlescape.EscapeSQL("REVOKE %n ON *.* FROM privassigntest", priv)
		require.NoError(t, err)
		tk.MustExec(sqlGrant)
	}
}

func TestInfoSchemaUserPrivileges(t *testing.T) {
	// Being able to read all privileges from information_schema.user_privileges requires a very specific set of permissions.
	// SUPER user is not sufficient. It was observed in MySQL to require SELECT on mysql.*
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER isnobody, isroot, isselectonmysqluser, isselectonmysql")
	tk.MustExec("GRANT SUPER ON *.* TO isroot")
	tk.MustExec("GRANT SELECT ON mysql.user TO isselectonmysqluser")
	tk.MustExec("GRANT SELECT ON mysql.* TO isselectonmysql")

	// First as Nobody
	tk.Session().Auth(&auth.UserIdentity{
		Username: "isnobody",
		Hostname: "localhost",
	}, nil, nil, nil)

	// I can see myself, but I can not see other users
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isnobody'@'%'"`).Check(testkit.Rows("'isnobody'@'%' def USAGE NO"))
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isroot'@'%'"`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isselectonmysqluser'@'%'"`).Check(testkit.Rows())

	// Basically the same result as as isselectonmysqluser
	tk.Session().Auth(&auth.UserIdentity{
		Username: "isselectonmysqluser",
		Hostname: "localhost",
	}, nil, nil, nil)

	// Now as isselectonmysqluser
	// Tests discovered issue that SELECT on mysql.user is not sufficient. It must be on mysql.*
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isnobody'@'%'"`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isroot'@'%'"`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isselectonmysqluser'@'%'"`).Check(testkit.Rows("'isselectonmysqluser'@'%' def USAGE NO"))
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isselectonmysql'@'%'"`).Check(testkit.Rows())

	// Now as root
	tk.Session().Auth(&auth.UserIdentity{
		Username: "isroot",
		Hostname: "localhost",
	}, nil, nil, nil)

	// I can see myself, but I can not see other users
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isnobody'@'%'"`).Check(testkit.Rows())
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isroot'@'%'"`).Check(testkit.Rows("'isroot'@'%' def SUPER NO"))
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isselectonmysqluser'@'%'"`).Check(testkit.Rows())

	// Now as isselectonmysqluser
	tk.Session().Auth(&auth.UserIdentity{
		Username: "isselectonmysql",
		Hostname: "localhost",
	}, nil, nil, nil)

	// Now as isselectonmysqluser
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isnobody'@'%'"`).Check(testkit.Rows("'isnobody'@'%' def USAGE NO"))
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isroot'@'%'"`).Check(testkit.Rows("'isroot'@'%' def SUPER NO"))
	tk.MustQuery(`SELECT * FROM information_schema.user_privileges WHERE grantee = "'isselectonmysqluser'@'%'"`).Check(testkit.Rows("'isselectonmysqluser'@'%' def USAGE NO"))

	// An anonymous account only sees its own column, table and schema grants.
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER ''@'localhost'`)
	rootTk.MustExec(`CREATE TABLE test.isanon (a INT)`)
	rootTk.MustExec(`GRANT SELECT(a) ON test.isanon TO 'isnobody'@'%'`)
	rootTk.MustExec(`GRANT INSERT ON test.isanon TO 'isnobody'@'%'`)
	rootTk.MustExec(`GRANT UPDATE ON test.* TO 'isnobody'@'%'`)
	rootTk.MustExec(`GRANT SELECT(a) ON test.isanon TO ''@'localhost'`)
	anonTk := testkit.NewTestKit(t, store)
	require.NoError(t, anonTk.Session().Auth(&auth.UserIdentity{Username: "", Hostname: "localhost"}, nil, nil, nil))
	anonTk.MustQuery(`SELECT grantee FROM information_schema.column_privileges`).Check(testkit.Rows("''@'localhost'"))
	anonTk.MustQuery(`SELECT grantee FROM information_schema.table_privileges`).Check(testkit.Rows())
	anonTk.MustQuery(`SELECT grantee FROM information_schema.schema_privileges`).Check(testkit.Rows())

	// IS_GRANTABLE of a column privilege reflects GRANT OPTION on its own table.
	rootTk.MustExec(`CREATE TABLE test.isgrant1 (a INT)`)
	rootTk.MustExec(`CREATE TABLE test.isgrant2 (a INT)`)
	rootTk.MustExec(`CREATE USER 'isgrantee'@'%'`)
	rootTk.MustExec(`GRANT SELECT(a) ON test.isgrant1 TO 'isgrantee'@'%' WITH GRANT OPTION`)
	rootTk.MustExec(`GRANT SELECT(a) ON test.isgrant2 TO 'isgrantee'@'%'`)
	rootTk.MustQuery(`SELECT table_name, is_grantable FROM information_schema.column_privileges WHERE grantee = "'isgrantee'@'%'" ORDER BY table_name`).
		Check(testkit.Rows("isgrant1 YES", "isgrant2 NO"))
}

func TestInfoSchemaUserAttributes(t *testing.T) {
	// USER_ATTRIBUTES visibility follows MySQL 8.0.22+ rules and requires SELECT or UPDATE
	// on mysql.user to see all rows. SUPER alone is not sufficient.
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE USER uanobody, uaroot, uaselectonmysqluser, uaselectonmysql, uacreateonly, uasystemholder")
	tk.MustExec(`CREATE USER uavictim@'%' ATTRIBUTE '{"secret": "victim-data"}'`)
	tk.MustExec(`ALTER USER root@'%' ATTRIBUTE '{"secret": "root-data"}'`)
	tk.MustExec("GRANT SUPER ON *.* TO uaroot")
	tk.MustExec("GRANT SELECT ON mysql.user TO uaselectonmysqluser")
	tk.MustExec("GRANT SELECT ON mysql.* TO uaselectonmysql")
	tk.MustExec("GRANT CREATE USER ON *.* TO uacreateonly")
	tk.MustExec("GRANT SYSTEM_USER ON *.* TO uasystemholder")

	authLocalhost := func(user string) {
		tk.Session().Auth(&auth.UserIdentity{
			Username: user,
			Hostname: "localhost",
		}, nil, nil, nil)
	}

	authLocalhost("uanobody")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows("uanobody"))

	authLocalhost("uaroot")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows("uaroot"))

	authLocalhost("uaselectonmysqluser")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows(
		"root", "uacreateonly", "uanobody", "uaroot", "uaselectonmysql", "uaselectonmysqluser", "uasystemholder", "uavictim",
	))

	authLocalhost("uaselectonmysql")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows(
		"root", "uacreateonly", "uanobody", "uaroot", "uaselectonmysql", "uaselectonmysqluser", "uasystemholder", "uavictim",
	))

	// CREATE USER without SYSTEM_USER: visible for self and all non-SYSTEM_USER accounts.
	authLocalhost("uacreateonly")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows(
		"uacreateonly", "uanobody", "uaselectonmysql", "uaselectonmysqluser", "uavictim",
	))

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("GRANT CREATE USER ON *.* TO uasystemholder")
	authLocalhost("uasystemholder")
	tk.MustQuery(`SELECT user FROM information_schema.user_attributes ORDER BY user`).Check(testkit.Rows(
		"root", "uacreateonly", "uanobody", "uaroot", "uaselectonmysql", "uaselectonmysqluser", "uasystemholder", "uavictim",
	))

	rootTk.MustExec(`CREATE USER 'ua_acct'@'%' ATTRIBUTE '{"k":"wild"}'`)
	rootTk.MustExec(`CREATE USER 'ua_acct'@'127.0.0.1' ATTRIBUTE '{"k":"exact"}'`)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "ua_acct", Hostname: "127.0.0.1"}, nil, nil, nil))
	tk.MustQuery(`SELECT user, host FROM information_schema.user_attributes ORDER BY user, host`).Check(testkit.Rows(
		"ua_acct 127.0.0.1",
	))
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "ua_acct", Hostname: "10.0.0.1"}, nil, nil, nil))
	tk.MustQuery(`SELECT user, host FROM information_schema.user_attributes ORDER BY user, host`).Check(testkit.Rows(
		"ua_acct %",
	))
}

// Issues https://github.com/pingcap/tidb/issues/25972 and https://github.com/pingcap/tidb/issues/26451
func TestGrantOptionAndRevoke(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("DROP USER IF EXISTS u1, u2, u3, ruser")
	tk.MustExec("CREATE USER u1, u2, u3, ruser")
	tk.MustExec("GRANT ALL ON *.* TO ruser WITH GRANT OPTION")
	tk.MustExec("GRANT SELECT ON *.* TO u1 WITH GRANT OPTION")
	tk.MustExec("GRANT UPDATE, DELETE on db.* TO u1")

	tk.Session().Auth(&auth.UserIdentity{
		Username: "ruser",
		Hostname: "localhost",
	}, nil, nil, nil)

	tk.MustQuery(`SHOW GRANTS FOR u1`).Check(testkit.Rows("GRANT SELECT ON *.* TO `u1`@`%` WITH GRANT OPTION", "GRANT UPDATE,DELETE ON `db`.* TO `u1`@`%`"))

	tk.MustExec("GRANT SELECT ON d1.* to u2")
	tk.MustExec("GRANT SELECT ON d2.* to u2 WITH GRANT OPTION")
	tk.MustExec("GRANT SELECT ON d3.* to u2")
	tk.MustExec("GRANT SELECT ON d4.* to u2")
	tk.MustExec("GRANT SELECT ON d5.* to u2")
	tk.MustQuery(`SHOW GRANTS FOR u2;`).Sort().Check(testkit.Rows(
		"GRANT SELECT ON `d1`.* TO `u2`@`%`",
		"GRANT SELECT ON `d2`.* TO `u2`@`%` WITH GRANT OPTION",
		"GRANT SELECT ON `d3`.* TO `u2`@`%`",
		"GRANT SELECT ON `d4`.* TO `u2`@`%`",
		"GRANT SELECT ON `d5`.* TO `u2`@`%`",
		"GRANT USAGE ON *.* TO `u2`@`%`",
	))

	tk.MustExec("grant all on hchwang.* to u3 with grant option")
	tk.MustQuery(`SHOW GRANTS FOR u3;`).Check(testkit.Rows("GRANT USAGE ON *.* TO `u3`@`%`", "GRANT ALL PRIVILEGES ON `hchwang`.* TO `u3`@`%` WITH GRANT OPTION"))
	tk.MustExec("revoke all on hchwang.* from u3")
	tk.MustQuery(`SHOW GRANTS FOR u3;`).Check(testkit.Rows("GRANT USAGE ON *.* TO `u3`@`%`", "GRANT USAGE ON `hchwang`.* TO `u3`@`%` WITH GRANT OPTION"))

	// Same again but with column privileges.

	tk.MustExec("DROP TABLE IF EXISTS test.testgrant")
	tk.MustExec("CREATE TABLE test.testgrant (a int)")
	tk.MustExec("grant all on test.testgrant to u3 with grant option")
	tk.MustExec("revoke all on test.testgrant from u3")
	tk.MustQuery(`SHOW GRANTS FOR u3`).Sort().Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `u3`@`%`",
		"GRANT USAGE ON `hchwang`.* TO `u3`@`%` WITH GRANT OPTION",
		"GRANT USAGE ON `test`.`testgrant` TO `u3`@`%` WITH GRANT OPTION",
	))
}

func createStoreAndPrepareDB(t *testing.T) kv.Storage {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create database if not exists test")
	tk.MustExec("create database if not exists test1")
	tk.MustExec("use test")
	tk.MustExec(`CREATE TABLE test(id INT NOT NULL DEFAULT 1, name varchar(255), PRIMARY KEY(id));`)
	tk.MustExec(fmt.Sprintf("create database if not exists %s;", mysql.SystemDB))
	tk.MustExec(metadef.CreateUserTable)
	tk.MustExec(metadef.CreateDBTable)
	tk.MustExec(metadef.CreateTablesPrivTable)
	tk.MustExec(metadef.CreateColumnsPrivTable)
	return store
}

func TestDashboardClientDynamicPriv(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE ROLE dc_r1")
	tk.MustExec("CREATE USER dc_u1")
	tk.MustExec("GRANT dc_r1 TO dc_u1")
	tk.MustExec("SET DEFAULT ROLE dc_r1 TO dc_u1")

	tk1 := testkit.NewTestKit(t, store)
	tk1.Session().Auth(&auth.UserIdentity{
		Username: "dc_u1",
		Hostname: "localhost",
	}, nil, nil, nil)
	tk1.MustQuery("SHOW GRANTS FOR CURRENT_USER()").Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `dc_u1`@`%`",
		"GRANT `dc_r1`@`%` TO `dc_u1`@`%`",
	))
	tk.MustExec("GRANT DASHBOARD_CLIENT ON *.* TO dc_r1")
	tk1.MustQuery("SHOW GRANTS FOR CURRENT_USER()").Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `dc_u1`@`%`",
		"GRANT `dc_r1`@`%` TO `dc_u1`@`%`",
		"GRANT DASHBOARD_CLIENT ON *.* TO `dc_u1`@`%`",
	))
	tk.MustExec("REVOKE DASHBOARD_CLIENT ON *.* FROM dc_r1")
	tk1.MustQuery("SHOW GRANTS FOR CURRENT_USER()").Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `dc_u1`@`%`",
		"GRANT `dc_r1`@`%` TO `dc_u1`@`%`",
	))
	tk.MustExec("GRANT DASHBOARD_CLIENT ON *.* TO dc_u1")
	tk1.MustQuery("SHOW GRANTS FOR CURRENT_USER()").Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `dc_u1`@`%`",
		"GRANT `dc_r1`@`%` TO `dc_u1`@`%`",
		"GRANT DASHBOARD_CLIENT ON *.* TO `dc_u1`@`%`",
	))
	tk.MustExec("REVOKE DASHBOARD_CLIENT ON *.* FROM dc_u1")
	tk1.MustQuery("SHOW GRANTS FOR CURRENT_USER()").Check(testkit.Rows(
		"GRANT USAGE ON *.* TO `dc_u1`@`%`",
		"GRANT `dc_r1`@`%` TO `dc_u1`@`%`",
	))
}

func TestGrantCreateTmpTables(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE DATABASE create_tmp_table_db")
	tk.MustExec("USE create_tmp_table_db")
	tk.MustExec("CREATE USER u1")
	tk.MustExec("CREATE TABLE create_tmp_table_table (a int)")
	tk.MustExec("GRANT CREATE TEMPORARY TABLES on create_tmp_table_db.* to u1")
	tk.MustExec("GRANT CREATE TEMPORARY TABLES on *.* to u1")
	tk.MustGetErrCode("GRANT CREATE TEMPORARY TABLES on create_tmp_table_db.tmp to u1", mysql.ErrIllegalGrantForTable)
	// Must set a session user to avoid null pointer dereference
	tk.Session().Auth(&auth.UserIdentity{
		Username: "root",
		Hostname: "localhost",
	}, nil, nil, nil)
	tk.MustQuery("SHOW GRANTS FOR u1").Check(testkit.Rows(
		"GRANT CREATE TEMPORARY TABLES ON *.* TO `u1`@`%`",
		"GRANT CREATE TEMPORARY TABLES ON `create_tmp_table_db`.* TO `u1`@`%`"))
	tk.MustExec("DROP USER u1")
	tk.MustExec("DROP DATABASE create_tmp_table_db")
}

func TestCreateTmpTablesPriv(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	createStmt := "CREATE TEMPORARY TABLE test.tmp(id int)"
	dropStmt := "DROP TEMPORARY TABLE IF EXISTS test.tmp"

	tk := testkit.NewTestKit(t, store)
	tk.MustExec(dropStmt)
	tk.MustExec("CREATE TABLE test.t(id int primary key)")
	tk.MustExec("CREATE SEQUENCE test.tmp")
	tk.MustExec("CREATE USER vcreate, vcreate_tmp, vcreate_tmp_all")
	tk.MustExec("GRANT CREATE, USAGE ON test.* TO vcreate")
	tk.MustExec("GRANT CREATE TEMPORARY TABLES, USAGE ON test.* TO vcreate_tmp")
	tk.MustExec("GRANT CREATE TEMPORARY TABLES, USAGE ON *.* TO vcreate_tmp_all")

	tk.Session().Auth(&auth.UserIdentity{Username: "vcreate", Hostname: "localhost"}, nil, nil, nil)
	err := tk.ExecToErr(createStmt)
	require.EqualError(t, err, "[planner:1044]Access denied for user 'vcreate'@'%' to database 'test'")
	tk.Session().Auth(&auth.UserIdentity{Username: "vcreate_tmp", Hostname: "localhost"}, nil, nil, nil)
	tk.MustExec(createStmt)
	tk.MustExec(dropStmt)
	tk.Session().Auth(&auth.UserIdentity{Username: "vcreate_tmp_all", Hostname: "localhost"}, nil, nil, nil)
	tk.MustExec(createStmt)

	tests := []struct {
		sql     string
		errcode int
	}{
		{
			sql: "create temporary table tmp(id int primary key)",
		},
		{
			sql: "insert into tmp value(1)",
		},
		{
			sql: "insert into tmp value(1) on duplicate key update id=1",
		},
		{
			sql: "replace tmp values(1)",
		},
		{
			sql:     "insert into tmp select * from t",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql: "update tmp set id=1 where id=1",
		},
		{
			sql:     "update tmp t1, t t2 set t1.id=t2.id where t1.id=t2.id",
			errcode: mysql.ErrColumnaccessDenied,
		},
		{
			sql: "delete from tmp where id=1",
		},
		{
			sql:     "delete t1 from tmp t1 join t t2 where t1.id=t2.id",
			errcode: mysql.ErrColumnaccessDenied,
		},
		{
			sql: "select * from tmp where id=1",
		},
		{
			sql: "select * from tmp where id in (1,2)",
		},
		{
			sql: "select * from tmp",
		},
		{
			sql:     "select * from tmp join t where tmp.id=t.id",
			errcode: mysql.ErrColumnaccessDenied,
		},
		{
			sql:     "(select * from tmp) union (select * from t)",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "create temporary table tmp1 like t",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "create table tmp(id int primary key)",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "create table t(id int primary key)",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql: "analyze table tmp",
		},
		{
			sql:     "analyze table tmp, t",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "lock stats tmp",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "unlock stats tmp",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "flush stats_delta tmp cluster",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "refresh stats tmp cluster",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql: "show create table tmp",
		},
		{
			sql:     "show create table t",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "drop sequence tmp",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "alter table tmp add column c1 char(10)",
			errcode: errno.ErrUnsupportedDDLOperation,
		},
		{
			sql: "truncate table tmp",
		},
		{
			sql:     "drop temporary table t",
			errcode: mysql.ErrBadTable,
		},
		{
			sql:     "drop table t",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql:     "drop table t, tmp",
			errcode: mysql.ErrTableaccessDenied,
		},
		{
			sql: "drop temporary table tmp",
		},
	}

	tk.Session().Auth(&auth.UserIdentity{Username: "vcreate_tmp", Hostname: "localhost"}, nil, nil, nil)
	tk.MustExec("use test")
	tk.MustExec(dropStmt)
	for _, test := range tests {
		if test.errcode == 0 {
			tk.MustExec(test.sql)
		} else {
			tk.MustGetErrCode(test.sql, test.errcode)
		}
	}
	for i, test := range tests {
		preparedStmt := fmt.Sprintf("prepare stmt%d from '%s'", i, test.sql)
		executeStmt := fmt.Sprintf("execute stmt%d", i)
		if test.errcode == 0 {
			tk.MustExec(preparedStmt)
			tk.MustExec(executeStmt)
		} else {
			_, err := tk.Exec(preparedStmt)
			if err != nil {
				tk.MustGetErrCode(preparedStmt, test.errcode)
			} else {
				tk.MustGetErrCode(executeStmt, test.errcode)
			}
		}
	}

	// A local temporary table with the name of a statistics table does not give access to the statistics.
	tk.Session().Auth(&auth.UserIdentity{Username: "vcreate_tmp_all", Hostname: "localhost"}, nil, nil, nil)
	for table, sql := range map[string]string{
		"stats_meta":         "SHOW STATS_META",
		"stats_histograms":   "SHOW STATS_HISTOGRAMS",
		"stats_buckets":      "SHOW STATS_BUCKETS",
		"stats_table_locked": "SHOW STATS_LOCKED",
	} {
		tk.MustExec("CREATE TEMPORARY TABLE mysql." + table + "(id int)")
		tk.MustGetErrCode(sql, mysql.ErrTableaccessDenied)
		tk.MustQuery("SELECT * FROM mysql." + table).Check(testkit.Rows())
	}
}

func TestGrantEvent(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE DATABASE event_db")
	tk.MustExec("USE event_db")
	tk.MustExec("CREATE USER u1")
	tk.MustExec("CREATE TABLE event_table (a int)")
	tk.MustExec("GRANT EVENT on event_db.* to u1")
	tk.MustExec("GRANT EVENT on *.* to u1")
	// Must set a session user to avoid null pointer dereferencing
	tk.Session().Auth(&auth.UserIdentity{
		Username: "root",
		Hostname: "localhost",
	}, nil, nil, nil)
	tk.MustQuery("SHOW GRANTS FOR u1").Check(testkit.Rows(
		"GRANT EVENT ON *.* TO `u1`@`%`",
		"GRANT EVENT ON `event_db`.* TO `u1`@`%`"))
	tk.MustExec("DROP USER u1")
	tk.MustExec("DROP DATABASE event_db")
}

func TestSkipGrantTable(t *testing.T) {
	restore := config.RestoreFunc()
	t.Cleanup(restore)
	config.UpdateGlobal(func(c *config.Config) { c.Security.SkipGrantTable = true })

	store := createStoreAndPrepareDB(t)

	// Issue 29317
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'test1'@'%';`)
	tk.MustExec(`GRANT BACKUP_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTORE_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RELOAD ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SHUTDOWN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_VARIABLES_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_STATUS_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_CONNECTION_ADMIN, CONNECTION_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_USER_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_TABLES_ADMIN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT PROCESS ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SHUTDOWN ON *.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SELECT, INSERT, UPDATE, DELETE ON mysql.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SELECT ON information_schema.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT SELECT ON performance_schema.* TO 'test1'@'%';`)
	tk.MustExec(`GRANT ALL PRIVILEGES ON *.* TO root;`)
	tk.MustExec(`revoke SHUTDOWN on *.* from root;`)
	tk.MustExec(`revoke CONFIG on *.* from root;`)

	tk.MustExec(`CREATE USER 'test2'@'%' IDENTIFIED BY '12345';`)
	tk.MustExec(`GRANT PROCESS, CONFIG ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT SHOW DATABASES ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT DASHBOARD_CLIENT ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_VARIABLES_ADMIN ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_STATUS_ADMIN ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_TABLES_ADMIN ON *.* TO 'test2'@'%';`)
	tk.MustExec(`GRANT RESTRICTED_USER_ADMIN ON *.* TO 'test2'@'%';`)
}

func TestIssue29823(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create user u1")
	tk.MustExec("create role r1")
	tk.MustExec("create table t1 (c1 int)")
	tk.MustExec("grant select on t1 to r1")
	tk.MustExec("grant r1 to u1")

	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "%"}, nil, nil, nil))
	tk2.MustExec("set role all")
	tk2.MustQuery("select current_role()").Check(testkit.Rows("`r1`@`%`"))
	tk2.MustQuery("select * from test.t1").Check(testkit.Rows())
	tk2.MustQuery("show databases like 'test'").Check(testkit.Rows("test"))
	tk2.MustQuery("show tables from test").Check(testkit.Rows("t1"))

	tk.MustExec("revoke r1 from u1")
	tk2.MustQuery("select current_role()").Check(testkit.Rows("`r1`@`%`"))
	err := tk2.ExecToErr("select * from test.t1")
	require.EqualError(t, err, "[planner:1142]SELECT command denied to user 'u1'@'%' for table 't1'")
	tk2.MustQuery("show databases like 'test'").Check(testkit.Rows())
	err = tk2.QueryToErr("show tables from test")
	require.EqualError(t, err, "[executor:1044]Access denied for user 'u1'@'%' to database 'test'")
}

func TestIssue37488(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE USER dba_test@'%';")
	tk.MustExec("GRANT SELECT,INSERT,UPDATE,DELETE ON test.* TO 'dba_test'@'%';")
	tk.MustExec("CREATE USER dba_test@'192.168.%';")
	tk.MustExec("GRANT SELECT,INSERT,UPDATE,DELETE,CREATE,DROP,ALTER ON test.* TO 'dba_test'@'192.168.%';")

	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "dba_test", Hostname: "192.168.13.15"}, nil, nil, nil))
	tk.MustQuery("select current_user()").Check(testkit.Rows("dba_test@192.168.%"))
	tk.MustExec("DROP TABLE IF EXISTS a;") // succ
}

func TestCheckPasswordExpired(t *testing.T) {
	sessionVars := variable.NewSessionVars(nil)
	sessionVars.GlobalVarsAccessor = variable.NewMockGlobalAccessor4Tests()
	record := privileges.NewUserRecord("%", "root")
	userPrivilege := privileges.NewUserPrivileges(privileges.NewHandle(nil, nil), nil)

	record.PasswordExpired = true
	_, err := userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.ErrorContains(t, err, "Your password has expired. To log in you must change it using a client that supports expired passwords")

	record.PasswordExpired = false
	err = sessionVars.GlobalVarsAccessor.SetGlobalSysVar(context.Background(), vardef.DefaultPasswordLifetime, "2")
	require.NoError(t, err)
	// use default_password_lifetime
	record.PasswordLifeTime = -1
	record.PasswordLastChanged = time.Now().AddDate(0, 0, -2)
	time.Sleep(time.Second)
	_, err = userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.ErrorContains(t, err, "Your password has expired. To log in you must change it using a client that supports expired passwords")
	record.PasswordLastChanged = time.Now().AddDate(0, 0, -1)
	_, err = userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.NoError(t, err)

	// never expire
	record.PasswordLifeTime = 0
	record.PasswordLastChanged = time.Now().AddDate(0, 0, -10)
	_, err = userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.NoError(t, err)

	// expire with the specified time
	record.PasswordLifeTime = 3
	record.PasswordLastChanged = time.Now().AddDate(0, 0, -3)
	time.Sleep(time.Second)
	_, err = userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.ErrorContains(t, err, "Your password has expired. To log in you must change it using a client that supports expired passwords")
	record.PasswordLastChanged = time.Now().AddDate(0, 0, -2)
	_, err = userPrivilege.CheckPasswordExpired(sessionVars, &record)
	require.NoError(t, err)
}

func TestPasswordExpireWithoutSandBoxMode(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'testuser'@'localhost' PASSWORD EXPIRE`)

	// PASSWORD EXPIRE
	user := &auth.UserIdentity{Username: "testuser", Hostname: "localhost"}
	tk := testkit.NewTestKit(t, store)
	err := tk.Session().Auth(user, nil, nil, nil)
	require.ErrorContains(t, err, "Your password has expired")

	// PASSWORD EXPIRE NEVER
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' IDENTIFIED BY '' PASSWORD EXPIRE NEVER`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)

	// PASSWORD EXPIRE INTERVAL N DAY
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' PASSWORD EXPIRE INTERVAL 2 DAY`)
	rootTk.MustExec(`UPDATE mysql.user SET password_last_changed = (now() - INTERVAL 1 DAY) where user='testuser'`)
	rootTk.MustExec(`FLUSH PRIVILEGES`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	rootTk.MustExec(`UPDATE mysql.user SET password_last_changed = (now() - INTERVAL 2 DAY) where user='testuser'`)
	rootTk.MustExec(`FLUSH PRIVILEGES`)
	time.Sleep(2 * time.Second)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.ErrorContains(t, err, "Your password has expired")

	// PASSWORD EXPIRE DEFAULT
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' PASSWORD EXPIRE DEFAULT`)
	rootTk.MustExec(`SET GLOBAL default_password_lifetime = 2`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.ErrorContains(t, err, "Your password has expired")
	rootTk.MustExec(`SET GLOBAL default_password_lifetime = 3`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
}

func TestPasswordExpireWithSandBoxMode(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'testuser'@'localhost' PASSWORD EXPIRE`)
	vardef.IsSandBoxModeEnabled.Store(true)

	// PASSWORD EXPIRE
	user := &auth.UserIdentity{Username: "testuser", Hostname: "localhost"}
	tk := testkit.NewTestKit(t, store)
	err := tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.True(t, tk.Session().InSandBoxMode())
	tk.Session().DisableSandBoxMode()

	// PASSWORD EXPIRE NEVER
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' IDENTIFIED BY '' PASSWORD EXPIRE NEVER`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.False(t, tk.Session().InSandBoxMode())

	// PASSWORD EXPIRE INTERVAL N DAY
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' PASSWORD EXPIRE INTERVAL 2 DAY`)
	rootTk.MustExec(`UPDATE mysql.user SET password_last_changed = (now() - INTERVAL 1 DAY) where user='testuser'`)
	rootTk.MustExec(`FLUSH PRIVILEGES`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.False(t, tk.Session().InSandBoxMode())
	rootTk.MustExec(`UPDATE mysql.user SET password_last_changed = (now() - INTERVAL 2 DAY) where user='testuser'`)
	rootTk.MustExec(`FLUSH PRIVILEGES`)
	time.Sleep(2 * time.Second)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.True(t, tk.Session().InSandBoxMode())
	tk.Session().DisableSandBoxMode()

	// PASSWORD EXPIRE DEFAULT
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' PASSWORD EXPIRE DEFAULT`)
	rootTk.MustExec(`SET GLOBAL default_password_lifetime = 2`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.True(t, tk.Session().InSandBoxMode())
	tk.Session().DisableSandBoxMode()
	rootTk.MustExec(`SET GLOBAL default_password_lifetime = 3`)
	err = tk.Session().Auth(user, nil, nil, nil)
	require.NoError(t, err)
	require.False(t, tk.Session().InSandBoxMode())
}

func TestVerificationInfoWithSessionTokenPlugin(t *testing.T) {
	// prepare signing certs
	tempDir := t.TempDir()
	certPath := filepath.Join(tempDir, "test1_cert.pem")
	keyPath := filepath.Join(tempDir, "test1_key.pem")
	err := util.CreateCertificates(certPath, keyPath, 4096, x509.RSA, x509.UnknownSignatureAlgorithm)
	require.NoError(t, err)
	sessionstates.SetKeyPath(keyPath)
	sessionstates.SetCertPath(certPath)

	// prepare user
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'testuser'@'localhost' PASSWORD EXPIRE`)
	// prepare session token
	token, err := sessionstates.CreateSessionToken("testuser", "localhost")
	require.NoError(t, err)
	tokenBytes, err := json.Marshal(token)
	require.NoError(t, err)

	// Test password expiration without sandbox.
	user := &auth.UserIdentity{Username: "testuser", Hostname: "localhost", AuthPlugin: mysql.AuthTiDBSessionToken}
	tk := testkit.NewTestKit(t, store)
	err = tk.Session().Auth(user, tokenBytes, nil, nil)
	require.NoError(t, err)
	require.False(t, tk.Session().InSandBoxMode())

	// Test password expiration with sandbox.
	vardef.IsSandBoxModeEnabled.Store(true)
	err = tk.Session().Auth(user, tokenBytes, nil, nil)
	require.NoError(t, err)
	require.False(t, tk.Session().InSandBoxMode())

	// Enable resource group.
	vardef.EnableResourceControl.Store(true)
	err = tk.Session().Auth(user, tokenBytes, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "default", tk.Session().GetSessionVars().ResourceGroupName)

	// Non-default resource group.
	rootTk.MustExec("CREATE RESOURCE GROUP rg1 RU_PER_SEC = 999")
	rootTk.MustExec(`ALTER USER 'testuser'@'localhost' RESOURCE GROUP rg1`)
	err = tk.Session().Auth(user, tokenBytes, nil, nil)
	require.NoError(t, err)
	require.Equal(t, "rg1", tk.Session().GetSessionVars().ResourceGroupName)

	// Loopback aliases still resolve to the same localhost privilege record.
	loopbackUser := &auth.UserIdentity{Username: "testuser", Hostname: "127.0.0.1", AuthPlugin: mysql.AuthTiDBSessionToken}
	require.NoError(t, tk.Session().Auth(loopbackUser, tokenBytes, nil, nil))

	// Wrong token
	err = tk.Session().Auth(user, nil, nil, nil)
	require.ErrorContains(t, err, "Access denied")

	// A valid token must not authenticate a different account, even when only
	// the username case or the matched host differs.
	rootTk.MustExec(`CREATE USER 'TESTUSER'@'localhost' IDENTIFIED BY 'other-password'`)
	rootTk.MustExec(`CREATE USER 'testuser'@'%' IDENTIFIED BY 'other-password'`)
	rootTk.MustExec(`GRANT ALL ON *.* TO 'TESTUSER'@'localhost', 'testuser'@'%'`)
	for _, target := range []*auth.UserIdentity{
		{Username: "TESTUSER", Hostname: "localhost", AuthPlugin: mysql.AuthTiDBSessionToken},
		{Username: "testuser", Hostname: "192.0.2.1", AuthPlugin: mysql.AuthTiDBSessionToken},
	} {
		t.Run(target.String(), func(t *testing.T) {
			targetTk := testkit.NewTestKit(t, store)
			err := targetTk.Session().Auth(target, tokenBytes, nil, nil)
			require.ErrorContains(t, err, "Access denied")
		})
	}
}

func TestNilHandleInSkipWithGrant(t *testing.T) {
	restore := config.RestoreFunc()
	oldSkipWithGrant := privileges.SkipWithGrant
	t.Cleanup(func() {
		privileges.SkipWithGrant = oldSkipWithGrant
		restore()
	})
	config.UpdateGlobal(func(c *config.Config) { c.Security.SkipGrantTable = true })
	privileges.SkipWithGrant = true
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// check ConnectionVerification
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: `%`}, nil, nil, nil))
	// check GetUserResources
	pc := privilege.GetPrivilegeManager(tk.Session())
	userLimit, err := pc.GetUserResources("root", "%")
	require.NoError(t, err)
	require.EqualValues(t, 0, userLimit)
}

func testShowGrantsSQLMode(t *testing.T, tk *testkit.TestKit, expected []string) {
	pc := privilege.GetPrivilegeManager(tk.Session())
	pc.MatchIdentity(context.Background(), "show_sql_mode", "localhost", false)
	gs, err := pc.ShowGrants(context.Background(), tk.Session(), &auth.UserIdentity{Username: "show_sql_mode", Hostname: "localhost"}, nil)
	require.NoError(t, err)
	require.Len(t, gs, 2)
	require.True(t, testutil.CompareUnorderedStringSlice(gs, expected), fmt.Sprintf("gs: %v, expected: %v", gs, expected))
}

func TestShowGrantsSQLMode(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	tk := testkit.NewTestKit(t, store)
	ctx, _ := tk.Session().(sessionctx.Context)
	tk.MustExec(`CREATE USER 'show_sql_mode'@'localhost' identified by '123';`)
	tk.MustExec(`GRANT Select ON test.* TO 'show_sql_mode'@'localhost';`)

	testShowGrantsSQLMode(t, tk, []string{
		"GRANT USAGE ON *.* TO `show_sql_mode`@`localhost`",
		"GRANT SELECT ON `test`.* TO `show_sql_mode`@`localhost`",
	})

	ctx.GetSessionVars().SQLMode = mysql.SetSQLMode(ctx.GetSessionVars().SQLMode, mysql.ModeANSIQuotes)
	testShowGrantsSQLMode(t, tk, []string{
		"GRANT USAGE ON *.* TO \"show_sql_mode\"@\"localhost\"",
		"GRANT SELECT ON \"test\".* TO \"show_sql_mode\"@\"localhost\"",
	})
}

func TestEnsureActiveUserCoverage(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("create user 'test'")
	tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil)

	cases := []struct {
		sql     string
		visited bool
	}{
		{"drop user if exists 'test1'", false},
		{"alter user test identified by 'test1'", false},
		{"set password for test = 'test2'", false},
		{"show create user test", false},
		{"create user test1", false},
		{"grant select on test.* to test1", false},
		{"show grants", true},
		{"show grants for 'test'@'%'", true},
	}

	for ith, c := range cases {
		var visited bool
		ctx := context.WithValue(context.Background(), "mock", &visited)
		rs, err := tk.ExecWithContext(ctx, c.sql)
		require.NoError(t, err)

		comment := fmt.Sprintf("testcase %d failed", ith)
		if rs != nil {
			tk.ResultSetToResultWithCtx(ctx, rs, comment)
		}
		require.Equal(t, c.visited, visited, comment)
	}
}

func TestSQLVariableAccelerateUserCreationUpdate(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	dom := domain.GetDomain(tk.Session())
	// 1. check the default variable value
	tk.MustQuery("select @@global.tidb_accelerate_user_creation_update").Check(testkit.Rows("0"))
	// trigger priv reload
	tk.MustExec("create user aaa")
	handle := dom.PrivilegeHandle()
	handle.CheckFullData(t, true)
	priv := handle.Get()
	require.False(t, priv.RequestVerificationForTest(nil, "bbb", "%", "test", "", "", mysql.SelectPriv))

	// 2. change the variable and check
	tk.MustExec("set @@global.tidb_accelerate_user_creation_update = on")
	tk.MustQuery("select @@global.tidb_accelerate_user_creation_update").Check(testkit.Rows("1"))
	require.True(t, vardef.AccelerateUserCreationUpdate.Load())
	tk.MustExec("create user bbb")
	handle.CheckFullData(t, false)
	// trigger priv reload, but data for bbb is not really loaded
	tk.MustExec("grant select on test.* to bbb")
	priv = handle.Get()
	// data for bbb is not loaded, because that user is not active
	// So this is **counterintuitive**, but it's still the expected behavior.
	require.False(t, priv.RequestVerificationForTest(nil, "bbb", "%", "test", "", "", mysql.SelectPriv))
	tk1 := testkit.NewTestKit(t, store)
	// if user bbb login, everything works as expected
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{Username: "bbb", Hostname: "localhost"}, nil, nil, nil))
	priv = handle.Get()
	require.True(t, priv.RequestVerificationForTest(nil, "bbb", "%", "test", "", "", mysql.SelectPriv))

	// The privilege views list the grants of all accounts, including those
	// that have never logged in to this node and so are not cached.
	tk.MustExec("create user ccc")
	tk.MustExec("create table test.acc (a int)")
	tk.MustExec("grant select(a) on test.acc to ccc")
	tk.MustExec("grant insert on test.acc to ccc")
	tk.MustExec("grant update on test.* to ccc")
	require.False(t, handle.Get().RequestVerificationForTest(nil, "ccc", "%", "test", "acc", "a", mysql.SelectPriv))
	rootTk := testkit.NewTestKit(t, store)
	require.NoError(t, rootTk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	for _, viewer := range []*testkit.TestKit{tk, rootTk} {
		viewer.MustQuery(`select table_name, column_name, privilege_type from information_schema.column_privileges where grantee = "'ccc'@'%'"`).
			Check(testkit.Rows("acc a SELECT"))
		viewer.MustQuery(`select table_name, privilege_type from information_schema.table_privileges where grantee = "'ccc'@'%'"`).
			Check(testkit.Rows("acc INSERT"))
		viewer.MustQuery(`select table_schema, privilege_type from information_schema.schema_privileges where grantee = "'ccc'@'%'"`).
			Check(testkit.Rows("test UPDATE"))
	}
	// Listing them does not load the other accounts into the cache.
	handle.CheckFullData(t, false)

	// 3. change the variable and check again
	tk.MustExec("set @@global.tidb_accelerate_user_creation_update = off")
	tk.MustQuery("select @@global.tidb_accelerate_user_creation_update").Check(testkit.Rows("0"))
	tk.MustExec("drop user aaa")
	handle.CheckFullData(t, true)
	priv = handle.Get()
	require.True(t, priv.RequestVerificationForTest(nil, "bbb", "%", "test", "", "", mysql.SelectPriv))
}

func TestGrantOptionWithSEMv2(t *testing.T) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("CREATE USER varuser1")
	rootTk.MustExec("CREATE USER varuser2")
	rootTk.MustExec("CREATE USER varuser3")
	rootTk.MustExec("CREATE USER varuser4")
	rootTk.MustExec("CREATE USER varuser5")
	rootTk.MustExec("CREATE USER grantee")

	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN, FILE ON *.* TO varuser1")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN, FILE ON *.* TO varuser2 WITH GRANT OPTION")
	rootTk.MustExec("GRANT RESTRICTED_PRIV_ADMIN ON *.* TO varuser3")
	rootTk.MustExec("GRANT RESTRICTED_PRIV_ADMIN ON *.* TO varuser4")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN, FILE ON *.* TO varuser4 WITH GRANT OPTION")
	rootTk.MustExec("GRANT SYSTEM_VARIABLES_ADMIN, DROP ON *.* TO varuser5 WITH GRANT OPTION")

	// SYSTEM_VARIABLES_ADMIN is not restricted, FILE and Drop are restricted.
	defer sem.SwitchToSEMForTest(t, sem.V2)()
	semv2.AddRestrictedPrivilegesForTest("Drop")
	defer semv2.RemoveRestrictedPrivilegesForTest("Drop")
	// try to grant SYSTEM_VARIABLES_ADMIN and FILE privilege to grantee with different user
	tk1 := testkit.NewTestKit(t, store)
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{Username: "varuser1", Hostname: "%"}, nil, nil, nil))
	err := tk1.ExecToErr("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO grantee")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the GRANT OPTION privilege(s) for this operation")
	err = tk1.ExecToErr("GRANT FILE ON *.* TO grantee")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_PRIV_ADMIN privilege(s) for this operation")

	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "varuser2", Hostname: "%"}, nil, nil, nil))
	err = tk2.ExecToErr("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO grantee")
	require.NoError(t, err)
	err = tk2.ExecToErr("GRANT FILE ON *.* TO grantee")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_PRIV_ADMIN privilege(s) for this operation")

	tk3 := testkit.NewTestKit(t, store)
	require.NoError(t, tk3.Session().Auth(&auth.UserIdentity{Username: "varuser3", Hostname: "%"}, nil, nil, nil))
	err = tk3.ExecToErr("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO grantee")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the GRANT OPTION privilege(s) for this operation")
	err = tk3.ExecToErr("GRANT FILE ON *.* TO grantee")
	require.EqualError(t, err, "[planner:8121]privilege check for 'FILE' fail")

	tk4 := testkit.NewTestKit(t, store)
	require.NoError(t, tk4.Session().Auth(&auth.UserIdentity{Username: "varuser4", Hostname: "%"}, nil, nil, nil))
	err = tk4.ExecToErr("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO grantee")
	require.NoError(t, err)
	err = tk4.ExecToErr("GRANT FILE ON *.* TO grantee")
	require.NoError(t, err)

	// Test grant drop
	tk5 := testkit.NewTestKit(t, store)
	require.NoError(t, tk5.Session().Auth(&auth.UserIdentity{Username: "varuser5", Hostname: "%"}, nil, nil, nil))
	err = tk5.ExecToErr("GRANT drop ON *.* TO grantee")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_PRIV_ADMIN privilege(s) for this operation")
}

func testProtectUserAndRoleWithRestrictedPrivileges(t *testing.T, semVer string) {
	store := createStoreAndPrepareDB(t)

	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("CREATE USER restricted_user")
	rootTk.MustExec("GRANT RESTRICTED_USER_ADMIN, SUPER, CREATE USER, SELECT ON *.* TO restricted_user WITH GRANT OPTION")
	rootTk.MustExec("CREATE USER normal_user")
	rootTk.MustExec("GRANT SUPER, CREATE USER, SELECT ON *.* TO normal_user WITH GRANT OPTION")

	rootTk.MustExec("CREATE USER restricted_user_1")
	rootTk.MustExec("GRANT RESTRICTED_USER_ADMIN ON *.* TO restricted_user_1")
	rootTk.MustExec("CREATE USER restricted_user_2")
	rootTk.MustExec("GRANT RESTRICTED_USER_ADMIN ON *.* TO restricted_user_2")
	rootTk.MustExec("CREATE USER restricted_user_3")
	rootTk.MustExec("GRANT RESTRICTED_USER_ADMIN ON *.* TO restricted_user_3")
	rootTk.MustExec("CREATE USER normal_user_1")

	defer sem.SwitchToSEMForTest(t, semVer)()
	// Accounts with RESTRICTED_USER_ADMIN are not allowed to be deleted unless we also have the
	// RESTRICTED_USER_ADMIN privilege
	tk1 := testkit.NewTestKit(t, store)
	require.NoError(t, tk1.Session().Auth(&auth.UserIdentity{Username: "normal_user", Hostname: "%"}, nil, nil, nil))
	err := tk1.ExecToErr("DROP USER restricted_user_1")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	tk2 := testkit.NewTestKit(t, store)
	require.NoError(t, tk2.Session().Auth(&auth.UserIdentity{Username: "restricted_user", Hostname: "%"}, nil, nil, nil))
	err = tk2.ExecToErr("DROP USER restricted_user_1")
	require.NoError(t, err)

	// Accounts with RESTRICTED_USER_ADMIN are not allowed to be altered unless we also have the
	// RESTRICTED_USER_ADMIN privilege
	tk3 := testkit.NewTestKit(t, store)
	require.NoError(t, tk3.Session().Auth(&auth.UserIdentity{Username: "normal_user", Hostname: "%"}, nil, nil, nil))
	err = tk3.ExecToErr("ALTER USER restricted_user_2 IDENTIFIED BY 'new_password'")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	tk4 := testkit.NewTestKit(t, store)
	require.NoError(t, tk4.Session().Auth(&auth.UserIdentity{Username: "restricted_user", Hostname: "%"}, nil, nil, nil))
	err = tk4.ExecToErr("ALTER USER restricted_user_2 IDENTIFIED BY 'new_password'")
	require.NoError(t, err)

	// Accounts with RESTRICTED_USER_ADMIN are not allowed to be granted or revoked unless we also
	// have the RESTRICTED_USER_ADMIN privilege
	tk5 := testkit.NewTestKit(t, store)
	require.NoError(t, tk5.Session().Auth(&auth.UserIdentity{Username: "normal_user", Hostname: "%"}, nil, nil, nil))
	err = tk5.ExecToErr("GRANT SELECT ON test.* TO restricted_user_3")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	err = tk5.ExecToErr("REVOKE SELECT ON test.* FROM restricted_user_3")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	tk6 := testkit.NewTestKit(t, store)
	require.NoError(t, tk6.Session().Auth(&auth.UserIdentity{Username: "restricted_user", Hostname: "%"}, nil, nil, nil))
	err = tk6.ExecToErr("GRANT SELECT ON test.* TO restricted_user_3")
	require.NoError(t, err)
	err = tk6.ExecToErr("REVOKE SELECT ON test.* FROM restricted_user_3")
	require.NoError(t, err)

	// Accounts with RESTRICTED_USER_ADMIN are not allowed to be granted/revoked as a role unless we
	// also have the RESTRICTED_USER_ADMIN privilege
	tk7 := testkit.NewTestKit(t, store)
	require.NoError(t, tk7.Session().Auth(&auth.UserIdentity{Username: "normal_user", Hostname: "%"}, nil, nil, nil))
	err = tk7.ExecToErr("GRANT restricted_user TO normal_user_1")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	err = tk7.ExecToErr("REVOKE restricted_user FROM normal_user_1")
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_USER_ADMIN privilege(s) for this operation")
	tk8 := testkit.NewTestKit(t, store)
	require.NoError(t, tk8.Session().Auth(&auth.UserIdentity{Username: "restricted_user", Hostname: "%"}, nil, nil, nil))
	err = tk8.ExecToErr("GRANT restricted_user TO normal_user_1")
	require.NoError(t, err)
	err = tk8.ExecToErr("REVOKE restricted_user FROM normal_user_1")
	require.NoError(t, err)
}

func TestProtectUserAndRoleWithRestrictedPrivileges(t *testing.T) {
	testProtectUserAndRoleWithRestrictedPrivileges(t, sem.V1)
	testProtectUserAndRoleWithRestrictedPrivileges(t, sem.V2)
}

func TestInsertValuesSubqueryChecksSelectPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE insert_subq_secret`)
	rootTk.MustExec(`CREATE TABLE insert_subq_secret.victim (id INT PRIMARY KEY, secret VARCHAR(32))`)
	rootTk.MustExec(`INSERT INTO insert_subq_secret.victim VALUES (1, 'topsecret')`)
	rootTk.MustExec(`CREATE DATABASE insert_subq_atk`)
	rootTk.MustExec(`CREATE TABLE insert_subq_atk.exfil (id INT, v VARCHAR(64))`)
	rootTk.MustExec(`CREATE USER 'insert_subq_low'@'%'`)
	// Only the attacker's own schema is granted; the victim schema is off limits.
	rootTk.MustExec(`GRANT SELECT, INSERT ON insert_subq_atk.* TO 'insert_subq_low'@'%'`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username: "insert_subq_low", Hostname: "%", AuthUsername: "insert_subq_low", AuthHostname: "%",
	}, nil, nil, nil))

	// A scalar subquery in the VALUES list must require SELECT on the source table,
	// exactly like `INSERT ... SELECT` does.
	err := tk.ExecToErr(`INSERT INTO insert_subq_atk.exfil VALUES (1, (SELECT secret FROM insert_subq_secret.victim WHERE id = 1))`)
	require.Error(t, err)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrColumnaccessDenied), "unexpected error: %v", err)
	require.Contains(t, err.Error(), "SELECT command denied")
	require.Contains(t, err.Error(), "'victim'")

	// The same read through INSERT ... SELECT is already checked.
	err = tk.ExecToErr(`INSERT INTO insert_subq_atk.exfil SELECT id, secret FROM insert_subq_secret.victim`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrColumnaccessDenied))

	// Once SELECT is granted the statement is allowed and the value is written.
	rootTk.MustExec(`GRANT SELECT ON insert_subq_secret.* TO 'insert_subq_low'@'%'`)
	tk.MustExec(`INSERT INTO insert_subq_atk.exfil VALUES (2, (SELECT secret FROM insert_subq_secret.victim WHERE id = 1))`)
	rootTk.MustQuery(`SELECT v FROM insert_subq_atk.exfil WHERE id = 2`).Check(testkit.Rows("topsecret"))
}

func TestSubqueryPreEvaluationChecksSelectPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE pre_eval_secret`)
	rootTk.MustExec(`CREATE TABLE pre_eval_secret.victim (id INT PRIMARY KEY, secret VARCHAR(32))`)
	rootTk.MustExec(`INSERT INTO pre_eval_secret.victim VALUES (1, 'topsecret')`)
	rootTk.MustExec(`CREATE DATABASE pre_eval_atk`)
	rootTk.MustExec(`CREATE USER 'pre_eval_low'@'%'`)
	rootTk.MustExec(`GRANT USAGE ON *.* TO 'pre_eval_low'@'%'`)
	rootTk.MustExec(`GRANT CREATE TEMPORARY TABLES ON pre_eval_atk.* TO 'pre_eval_low'@'%'`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username: "pre_eval_low", Hostname: "%", AuthUsername: "pre_eval_low", AuthHostname: "%",
	}, nil, nil, nil))
	tk.MustExec(`USE pre_eval_atk`)

	err := tk.ExecToErr(`SELECT * FROM pre_eval_secret.victim`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)

	// Non-correlated subqueries are pre-evaluated while the plan is built,
	// before the statement-level privilege check. They must be denied without
	// running: UUID_TO_BIN echoes its argument in the error text, so executing
	// them used to leak the value through error 1411 (WH-0747 / WH-0678).
	for _, tc := range []struct {
		sql string
		err *terror.Error
	}{
		{`SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)`, plannererrors.ErrColumnaccessDenied},
		{`SELECT (SELECT IF(SUBSTRING(secret, 1, 1) = 't', UUID_TO_BIN(secret), 0) FROM pre_eval_secret.victim WHERE id = 1)`, plannererrors.ErrColumnaccessDenied},
		{`SELECT (SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1))`, plannererrors.ErrColumnaccessDenied},
		{`SELECT (SELECT (SELECT UUID_TO_BIN('bad')) FROM pre_eval_secret.victim)`, plannererrors.ErrTableaccessDenied},
		{`SELECT (SELECT (SELECT 1) FROM pre_eval_secret.victim)`, plannererrors.ErrTableaccessDenied},
		{`SELECT EXISTS(SELECT 1 FROM pre_eval_secret.victim WHERE id = 1 AND UUID_TO_BIN(secret) IS NULL)`, plannererrors.ErrColumnaccessDenied},
		{`SET @v = (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)`, plannererrors.ErrColumnaccessDenied},
		{`SELECT (SELECT UUID_TO_BIN('bad')) FROM pre_eval_secret.victim`, plannererrors.ErrTableaccessDenied},
		{`SELECT 1 FROM pre_eval_secret.victim WHERE 1 = (SELECT UUID_TO_BIN('bad'))`, plannererrors.ErrTableaccessDenied},
		{`SELECT (SELECT UUID_TO_BIN(SUBSTRING(GROUP_CONCAT(user, host, authentication_string), 1, 100)) FROM mysql.user)`, plannererrors.ErrColumnaccessDenied},
	} {
		err := tk.ExecToErr(tc.sql)
		require.True(t, terror.ErrorEqual(err, tc.err), "sql: %s, unexpected error: %v", tc.sql, err)
		require.Contains(t, err.Error(), "SELECT command denied")
		require.NotContains(t, err.Error(), "topsecret")
	}

	// Outer FROM/DML target privileges must be checked before a top-level
	// subquery is pre-evaluated, so an existing denied table cannot be told
	// apart from a missing table through timing.
	start := time.Now()
	err = tk.ExecToErr(`SELECT (SELECT SLEEP(3)) FROM pre_eval_secret.victim`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "subquery should not run before outer FROM privilege check")

	err = tk.ExecToErr(`INSERT INTO pre_eval_secret.victim VALUES (2, (SELECT UUID_TO_BIN('bad')))`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)
	require.Contains(t, err.Error(), "INSERT command denied")

	start = time.Now()
	err = tk.ExecToErr(`UPDATE pre_eval_secret.victim SET secret = (SELECT SLEEP(3))`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrColumnaccessDenied), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "subquery should not run before UPDATE target privilege check")

	err = tk.ExecToErr(`DELETE FROM pre_eval_secret.victim WHERE id = (SELECT UUID_TO_BIN('bad'))`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)

	// Local temporary tables are exempt from privilege checks; the early
	// subquery check must keep that exemption.
	tk.MustExec(`CREATE TEMPORARY TABLE tmp_local (v INT)`)
	tk.MustExec(`INSERT INTO tmp_local VALUES (1)`)
	tk.MustQuery(`SELECT (SELECT v FROM tmp_local)`).Check(testkit.Rows("1"))

	// Correlated subqueries are not pre-evaluated; they keep relying on the
	// statement-level check, so the denial is unchanged.
	err = tk.ExecToErr(`SELECT (SELECT secret FROM pre_eval_secret.victim WHERE victim.id = tmp_local.v) FROM tmp_local`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrColumnaccessDenied), "unexpected error: %v", err)

	// With SELECT granted the same statements behave as before.
	rootTk.MustExec(`GRANT SELECT ON pre_eval_secret.* TO 'pre_eval_low'@'%'`)
	tk.MustQuery(`SELECT (SELECT secret FROM pre_eval_secret.victim WHERE id = 1)`).Check(testkit.Rows("topsecret"))
	tk.MustQuery(`SELECT EXISTS(SELECT 1 FROM pre_eval_secret.victim WHERE id = 1)`).Check(testkit.Rows("1"))
	tk.MustExec(`SET @v = (SELECT secret FROM pre_eval_secret.victim WHERE id = 1)`)
	tk.MustQuery(`SELECT @v`).Check(testkit.Rows("topsecret"))
	tk.MustQuery(`SELECT (SELECT secret FROM pre_eval_secret.victim WHERE victim.id = tmp_local.v) FROM tmp_local`).Check(testkit.Rows("topsecret"))
}

func TestSubqueryPreEvaluationDefinerView(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE definer_secret`)
	rootTk.MustExec(`CREATE TABLE definer_secret.base (id INT PRIMARY KEY, c INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.base VALUES (1, 42)`)
	// Default views are SQL SECURITY DEFINER. The bodies hold non-correlated
	// subqueries over a base table the caller is not allowed to read.
	rootTk.MustExec(`CREATE VIEW definer_secret.v AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_exists AS SELECT EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1) AS x`)
	// JOIN ON subqueries in a DEFINER view body must also pre-evaluate cleanly
	// for a caller who only has SELECT on the view.
	rootTk.MustExec(`CREATE VIEW definer_secret.v_join AS SELECT l.id FROM definer_secret.base l JOIN definer_secret.base r ON r.c = (SELECT MAX(c) FROM definer_secret.base)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_left_join AS SELECT l.id FROM definer_secret.base l LEFT JOIN definer_secret.base r ON r.c = (SELECT MAX(c) FROM definer_secret.base)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_on_exists AS SELECT l.id FROM definer_secret.base l JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_left_on_exists AS SELECT l.id FROM definer_secret.base l LEFT JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)`)
	// The internal subquery column must not show up in a wildcard expansion.
	rootTk.MustExec(`CREATE VIEW definer_secret.v_join_star AS SELECT * FROM definer_secret.base l JOIN (SELECT id AS rid, c AS rc FROM definer_secret.base) r ON r.rc = (SELECT MAX(c) FROM definer_secret.base)`)
	// Outer joins with ON subqueries must keep inner-side columns nullable so
	// null-rejected predicates and outer join elimination work correctly.
	rootTk.MustExec(`CREATE TABLE definer_secret.left_tbl (id INT PRIMARY KEY, k INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.left_tbl VALUES (1, 42), (2, 100)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.right_tbl (id INT PRIMARY KEY, k INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.right_tbl VALUES (1, 42), (3, 200)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_left_join_nullable AS SELECT l.id AS lid, r.c AS rc FROM definer_secret.left_tbl l LEFT JOIN definer_secret.base r ON l.k = r.c AND r.c = (SELECT MAX(c) FROM definer_secret.base)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_right_join_nullable AS SELECT l.c AS lc, r.id AS rid FROM definer_secret.base l RIGHT JOIN definer_secret.right_tbl r ON l.c = r.k AND r.k = (SELECT MAX(c) FROM definer_secret.base)`)
	// Column references after an ON subquery in a RIGHT JOIN must still resolve.
	rootTk.MustExec(`CREATE VIEW definer_secret.v_right_on_col AS SELECT r.id FROM definer_secret.base l RIGHT JOIN definer_secret.base r ON (SELECT 1) = l.id`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_right_on_exists_col AS SELECT r.id FROM definer_secret.base l RIGHT JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1) AND l.id = 1`)
	// LATERAL JOIN ON subqueries inside DEFINER views pre-evaluate to constants
	// and must keep the LATERAL ON condition valid.
	rootTk.MustExec(`CREATE VIEW definer_secret.v_lateral_on AS SELECT t1.id, t2.c FROM definer_secret.base t1 LEFT JOIN LATERAL (SELECT t1.c + 1 AS c) t2 ON t2.c = (SELECT MAX(c) + 1 FROM definer_secret.base)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_lateral_on_exists AS SELECT t1.id, t2.c FROM definer_secret.base t1 LEFT JOIN LATERAL (SELECT t1.c + 1 AS c) t2 ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.leak_base (id INT PRIMARY KEY, secret VARCHAR(32))`)
	rootTk.MustExec(`INSERT INTO definer_secret.leak_base VALUES (1, 'topsecret')`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_leak AS SELECT (SELECT secret FROM definer_secret.leak_base WHERE id = 1) AS x`)
	rootTk.MustExec(`CREATE TABLE definer_secret.allowed_base (id INT PRIMARY KEY, secret VARCHAR(32))`)
	rootTk.MustExec(`INSERT INTO definer_secret.allowed_base VALUES (1, 'oracle')`)
	rootTk.MustExec(`CREATE TABLE definer_secret.denied_base (id INT PRIMARY KEY)`)
	rootTk.MustExec(`INSERT INTO definer_secret.denied_base VALUES (1)`)
	rootTk.MustExec(`CREATE USER 'definer_low'@'%'`)
	rootTk.MustExec(`CREATE USER 'definer_noview'@'%'`)
	// The definer has no SELECT on the base table, so the body is invalid.
	rootTk.MustExec(`CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_bad AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	rootTk.MustExec(`CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_bad_noview AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	// The definer can read the subquery table but not the FROM table; the body is
	// invalid as a whole, so the subquery must not run before that is known.
	rootTk.MustExec(`GRANT SELECT ON definer_secret.allowed_base TO 'definer_low'@'%'`)
	rootTk.MustExec(`CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_partial_bad AS SELECT (SELECT SLEEP(3) FROM definer_secret.allowed_base WHERE id = 1) AS x FROM definer_secret.denied_base`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_exists TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_join TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_left_join TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_on_exists TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_left_on_exists TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_join_star TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_left_join_nullable TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_right_join_nullable TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_right_on_col TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_right_on_exists_col TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_lateral_on TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_lateral_on_exists TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_bad TO 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_partial_bad TO 'definer_low'@'%'`)
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_inv TO 'definer_low'@'%'`)
	// An INVOKER view expanded inside a pre-evaluated subquery must still verify
	// the view body's own table privileges before running a nested subquery.
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_nested AS SELECT (SELECT SLEEP(3)) AS x FROM definer_secret.base`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_inv_nested TO 'definer_low'@'%'`)
	// Top-level INVOKER views whose caller lacks SELECT on the view itself must
	// not pre-evaluate body subqueries before the view privilege is checked.
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_sleep AS SELECT (SELECT SLEEP(3)) AS x`)
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_ok AS SELECT (SELECT MAX(id) FROM definer_secret.allowed_base) AS x FROM definer_secret.allowed_base`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_inv_ok TO 'definer_low'@'%'`)
	// Nested DEFINER views: the inner view is verified against the outer definer,
	// so the caller needs SELECT on the outer view only.
	rootTk.MustExec(`CREATE VIEW definer_secret.inner_v AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	rootTk.MustExec(`CREATE VIEW definer_secret.outer_v AS SELECT x FROM definer_secret.inner_v`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_outer_sub AS SELECT (SELECT x FROM definer_secret.inner_v) AS y`)
	// Issue #75540: valid DEFINER views must keep normal subquery pre-evaluation
	// and constant folding so their plans match the view body executed directly.
	rootTk.MustExec(`CREATE TABLE definer_secret.corr_t (id INT PRIMARY KEY, a INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.corr_t VALUES (1,10),(2,20)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.cfg (k INT PRIMARY KEY, offset_val INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.cfg VALUES (1,5)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_corr_agg AS SELECT (SELECT SUM(t.a + (SELECT offset_val FROM definer_secret.cfg WHERE k = 1))) AS total FROM definer_secret.corr_t t`)
	rootTk.MustExec(`CREATE TABLE definer_secret.dist_t (id INT PRIMARY KEY, a INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.dist_t VALUES (1,10),(2,10),(3,20)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.dist_cfg (k INT PRIMARY KEY, c INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.dist_cfg VALUES (1,1)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_dist AS SELECT DISTINCT a FROM definer_secret.dist_t ORDER BY a, (SELECT c FROM definer_secret.dist_cfg WHERE k = 1) LIMIT 10`)
	rootTk.MustExec(`CREATE TABLE definer_secret.win_t (a INT PRIMARY KEY)`)
	rootTk.MustExec(`INSERT INTO definer_secret.win_t VALUES (10),(20)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.win_cfg (k INT PRIMARY KEY, bkt INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.win_cfg VALUES (1,2)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_win_ntile AS SELECT a, NTILE((SELECT bkt FROM definer_secret.win_cfg WHERE k = 1)) OVER (ORDER BY a) AS bucket FROM definer_secret.win_t`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_win_lag AS SELECT a, LAG(a, 1, (SELECT bkt FROM definer_secret.win_cfg WHERE k = 1)) OVER (ORDER BY a) AS val FROM definer_secret.win_t`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_win_lead AS SELECT a, LEAD(a, 1, (SELECT bkt FROM definer_secret.win_cfg WHERE k = 1)) OVER (ORDER BY a) AS val FROM definer_secret.win_t`)
	for _, v := range []string{"v_corr_agg", "v_dist", "v_win_ntile", "v_win_lag", "v_win_lead"} {
		rootTk.MustExec(`GRANT SELECT ON definer_secret.` + v + ` TO 'definer_low'@'%'`)
	}
	// DEFINER views must also avoid pre-evaluating body subqueries before both
	// the definer body verification and the caller's view SELECT check pass.
	rootTk.MustExec(`CREATE VIEW definer_secret.v_def_sleep AS SELECT (SELECT SLEEP(3)) AS x`)
	rootTk.MustExec(`CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_def_leak AS SELECT (SELECT secret FROM definer_secret.leak_base WHERE id = 1) AS x`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_def_leak TO 'definer_low'@'%'`)
	// An INVOKER view nested in a DEFINER view is verified with the enclosing
	// view's definer privileges.
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.inv_inner AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x`)
	rootTk.MustExec(`CREATE VIEW definer_secret.outer_of_inv AS SELECT x FROM definer_secret.inv_inner`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.outer_of_inv TO 'definer_low'@'%'`)
	// The inner DEFINER view's definer lacks the inner FROM table privilege while
	// having the subquery table privilege; the outer view definer has both.
	// The inner body must be checked against the inner definer before its
	// subquery is pre-evaluated, not against the outer definer.
	rootTk.MustExec(`GRANT SELECT ON definer_secret.denied_base TO 'definer_low'@'%'`)
	rootTk.MustExec(`CREATE DEFINER='definer_low'@'%' VIEW definer_secret.inner_partial_bad AS SELECT (SELECT SLEEP(3) FROM definer_secret.allowed_base WHERE id = 1) AS x FROM definer_secret.denied_base`)
	rootTk.MustExec(`CREATE VIEW definer_secret.outer_of_partial_bad AS SELECT x FROM definer_secret.inner_partial_bad`)
	rootTk.MustExec(`REVOKE SELECT ON definer_secret.denied_base FROM 'definer_low'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.outer_of_partial_bad TO 'definer_low'@'%'`)
	rootTk.MustExec(`CREATE USER 'definer_outeronly'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.outer_v TO 'definer_outeronly'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON definer_secret.v_outer_sub TO 'definer_outeronly'@'%'`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username: "definer_low", Hostname: "%", AuthUsername: "definer_low", AuthHostname: "%",
	}, nil, nil, nil))

	// The caller only needs SELECT on the view; the definer's privileges cover
	// the base table. Body subqueries are checked against the definer's privileges
	// and pre-evaluated as usual.
	tk.MustQuery(`SELECT * FROM definer_secret.v`).Check(testkit.Rows("42"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_exists`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT (SELECT x FROM definer_secret.v) AS y`).Check(testkit.Rows("42"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_join`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_left_join`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_on_exists`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_left_on_exists`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_join_star`).Check(testkit.Rows("1 42 1 42"))
	tk.MustQuery(`SELECT lid, rc FROM definer_secret.v_left_join_nullable WHERE rc IS NULL`).Check(testkit.Rows("2 <nil>"))
	tk.MustQuery(`SELECT lc, rid FROM definer_secret.v_right_join_nullable WHERE lc IS NULL`).Check(testkit.Rows("<nil> 3"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_right_on_col`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_right_on_exists_col`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_lateral_on`).Check(testkit.Rows("1 43"))
	tk.MustQuery(`SELECT * FROM definer_secret.v_lateral_on_exists`).Check(testkit.Rows("1 43"))

	// A definer without the required privileges still invalidates the view, and
	// the subquery must not run before that is known.
	err := tk.ExecToErr(`SELECT * FROM definer_secret.v_bad`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)

	// The definer has the subquery table privilege but lacks the FROM table
	// privilege. The subquery must not be pre-evaluated before the whole-body
	// verification fails, otherwise its timing (or error) leaks data.
	start := time.Now()
	err = tk.ExecToErr(`SELECT * FROM definer_secret.v_partial_bad`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "subquery should not be pre-evaluated before definer verification")

	// Without SELECT on the view the statement is denied before any subquery
	// runs, so its value cannot leak through error 1411 or timing.
	noviewTk := testkit.NewTestKit(t, store)
	require.NoError(t, noviewTk.Session().Auth(&auth.UserIdentity{
		Username: "definer_noview", Hostname: "%", AuthUsername: "definer_noview", AuthHostname: "%",
	}, nil, nil, nil))
	// An invalid DEFINER view keeps reporting ErrViewInvalid even when the caller
	// lacks SELECT on the view itself (existing MySQL-compatible semantics).
	err = noviewTk.ExecToErr(`SELECT * FROM definer_secret.v_bad_noview`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)
	err = noviewTk.ExecToErr(`SELECT UUID_TO_BIN(x) FROM definer_secret.v_leak`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)
	require.NotContains(t, err.Error(), "topsecret")

	// The caller lacks SELECT on the INVOKER view itself: body subqueries must
	// not run before that privilege is checked, and a body build error must not
	// replace the access-denied error.
	start = time.Now()
	err = tk.ExecToErr(`SELECT * FROM definer_secret.v_inv_sleep`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "INVOKER view body subquery should not run before view privilege check")

	outerTk := testkit.NewTestKit(t, store)
	require.NoError(t, outerTk.Session().Auth(&auth.UserIdentity{
		Username: "definer_outeronly", Hostname: "%", AuthUsername: "definer_outeronly", AuthHostname: "%",
	}, nil, nil, nil))
	outerTk.MustQuery(`SELECT * FROM definer_secret.outer_v`).Check(testkit.Rows("42"))
	outerTk.MustQuery(`SELECT * FROM definer_secret.v_outer_sub`).Check(testkit.Rows("42"))

	// Regression tests for #75540: folding pre-evaluated subqueries in DEFINER
	// views preserves aggregate, DISTINCT ORDER BY, and window function plans.
	tk.MustQuery(`SELECT total FROM definer_secret.v_corr_agg ORDER BY total`).Check(testkit.Rows("40"))
	tk.MustQuery(`SELECT a FROM definer_secret.v_dist`).Check(testkit.Rows("10", "20"))
	tk.MustQuery(`SELECT a, bucket FROM definer_secret.v_win_ntile ORDER BY a`).Check(testkit.Rows("10 1", "20 2"))
	tk.MustQuery(`SELECT a, val FROM definer_secret.v_win_lag ORDER BY a`).Check(testkit.Rows("10 2", "20 10"))
	tk.MustQuery(`SELECT a, val FROM definer_secret.v_win_lead ORDER BY a`).Check(testkit.Rows("10 20", "20 2"))
	tk.MustQuery(`SELECT * FROM definer_secret.outer_of_inv`).Check(testkit.Rows("42"))

	// The caller has SELECT on the view and can query it normally, but cannot
	// leak definer-inaccessible data by forcing pre-evaluation.
	err = tk.ExecToErr(`SELECT UUID_TO_BIN(x) FROM definer_secret.v_def_leak`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)
	require.NotContains(t, err.Error(), "topsecret")

	// Without SELECT on the view, a valid DEFINER view body subquery must not
	// run before the caller's view privilege is checked.
	start = time.Now()
	err = noviewTk.ExecToErr(`SELECT * FROM definer_secret.v_def_sleep`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "DEFINER view body subquery should not run before caller view privilege check")

	// The inner DEFINER view must be verified with its own definer (not the
	// outer view's definer) before its SLEEP subquery is pre-evaluated.
	start = time.Now()
	err = tk.ExecToErr(`SELECT * FROM definer_secret.outer_of_partial_bad`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "inner DEFINER view subquery should not run before inner definer body verification")

	// An INVOKER view runs with the caller's privileges. With column-level
	// privilege enforcement, missing base column privileges inside the INVOKER
	// view body report ErrViewInvalid (1356) while still blocking subquery pre-evaluation.
	err = tk.ExecToErr(`SELECT * FROM definer_secret.v_inv`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)

	// The view body owns no privilege on base, so the nested SLEEP subquery must
	// not be pre-evaluated before ErrViewInvalid is returned.
	start = time.Now()
	err = tk.ExecToErr(`SELECT (SELECT x FROM definer_secret.v_inv_nested) FROM definer_secret.allowed_base`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "unexpected error: %v", err)
	require.Less(t, time.Since(start), 1500*time.Millisecond, "nested subquery in INVOKER view should not run before privilege check")

	// When the caller has the base table privilege, a top-level INVOKER view
	// with an uncorrelated subquery in its body still resolves normally.
	tk.MustQuery(`SELECT * FROM definer_secret.v_inv_ok`).Check(testkit.Rows("1"))
	tk.MustQuery(`SELECT (SELECT x FROM definer_secret.v_inv_ok)`).Check(testkit.Rows("1"))

	// An uncorrelated EXISTS in a DEFINER view body must keep the outer
	// aggregation's functional dependencies so ONLY_FULL_GROUP_BY validation
	// still runs on the view definition.
	groupTk := testkit.NewTestKit(t, store)
	groupTk.MustExec(`SET SESSION tidb_enable_new_only_full_group_by_check = ON`)
	groupTk.MustExec(`SET SESSION sql_mode = ''`)
	groupTk.MustExec(`CREATE TABLE definer_secret.group_t (a INT, b INT)`)
	groupTk.MustExec(`INSERT INTO definer_secret.group_t VALUES (1, 10), (2, 10)`)
	groupTk.MustExec(`CREATE VIEW definer_secret.v_group_bad AS SELECT a, COUNT(*) AS cnt, EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b`)
	groupTk.MustExec(`CREATE VIEW definer_secret.v_group_ok AS SELECT b, COUNT(*) AS cnt, EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b`)
	groupTk.MustExec(`CREATE VIEW definer_secret.v_group_not_exists_bad AS SELECT a, COUNT(*) AS cnt, NOT EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b`)
	groupTk.MustExec(`CREATE VIEW definer_secret.v_group_not_exists_ok AS SELECT b, COUNT(*) AS cnt, NOT EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b`)
	groupTk.MustExec(`CREATE VIEW definer_secret.v_group_scalar_ok AS SELECT b, COUNT(*) AS cnt, (SELECT 1) AS s FROM definer_secret.group_t GROUP BY b`)
	groupTk.MustExec(`SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'`)
	err = groupTk.ExecToErr(`SELECT * FROM definer_secret.v_group_bad`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrFieldNotInGroupBy), "unexpected error: %v", err)
	err = groupTk.ExecToErr(`SELECT * FROM definer_secret.v_group_not_exists_bad`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrFieldNotInGroupBy), "unexpected error: %v", err)
	groupTk.MustQuery(`SELECT * FROM definer_secret.v_group_ok`).Check(testkit.Rows("10 2 1"))
	groupTk.MustQuery(`SELECT * FROM definer_secret.v_group_not_exists_ok`).Check(testkit.Rows("10 2 0"))
	groupTk.MustQuery(`SELECT * FROM definer_secret.v_group_scalar_ok`).Check(testkit.Rows("10 2 1"))

	// A 1242 produced during view body expansion is reported as ErrViewInvalid
	// immediately, as in pre-#75263 master, rather than deferred into lazy
	// ON DUPLICATE KEY UPDATE handling that leaves names unresolved.
	rootTk.MustExec(`CREATE TABLE definer_secret.lazy1242_src (a INT)`)
	rootTk.MustExec(`INSERT INTO definer_secret.lazy1242_src VALUES (1)`)
	rootTk.MustExec(`CREATE VIEW definer_secret.v_def_lazy1242 AS SELECT (SELECT a FROM definer_secret.lazy1242_src) AS x`)
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_lazy1242 AS SELECT (SELECT a FROM definer_secret.lazy1242_src) AS x`)
	rootTk.MustExec(`INSERT INTO definer_secret.lazy1242_src VALUES (2)`)
	rootTk.MustExec(`CREATE TABLE definer_secret.lazy1242_dst (id INT PRIMARY KEY, a INT)`)
	for _, view := range []string{"v_def_lazy1242", "v_inv_lazy1242"} {
		err = rootTk.ExecToErr(`INSERT INTO definer_secret.lazy1242_dst VALUES (1, 0) ON DUPLICATE KEY UPDATE a = (SELECT missing_col FROM definer_secret.` + view + `)`)
		require.True(t, terror.ErrorEqual(err, plannererrors.ErrViewInvalid), "view %s: unexpected error: %v", view, err)
	}
	rootTk.MustQuery(`SELECT * FROM definer_secret.lazy1242_dst`).Check(testkit.Rows())

	// Lazy 1242 outside views keeps its pre-existing ResolveOnDuplicate behavior.
	rootTk.MustExec(`INSERT INTO definer_secret.lazy1242_dst VALUES (1, 0) ON DUPLICATE KEY UPDATE a = (SELECT a FROM definer_secret.lazy1242_src)`)
	rootTk.MustQuery(`SELECT * FROM definer_secret.lazy1242_dst`).Check(testkit.Rows("1 0"))
	rootTk.MustGetErrCode(`INSERT INTO definer_secret.lazy1242_dst VALUES (1, 0) ON DUPLICATE KEY UPDATE a = (SELECT a FROM definer_secret.lazy1242_src)`, mysql.ErrSubqueryNo1Row)
	rootTk.MustQuery(`SELECT * FROM definer_secret.lazy1242_dst`).Check(testkit.Rows("1 0"))
}

func TestSubqueryPreEvaluationSEMSysVar(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE USER 'sem_low'@'%'`)
	rootTk.MustExec(`CREATE USER 'sem_admin'@'%'`)
	rootTk.MustExec(`GRANT SUPER, RESTRICTED_VARIABLES_ADMIN ON *.* TO 'sem_admin'@'%'`)

	origVer := mysql.TiDBReleaseVersion
	mysql.TiDBReleaseVersion = "v9.0.0"
	t.Cleanup(func() {
		mysql.TiDBReleaseVersion = origVer
		semv2.Disable()
	})
	require.NoError(t, semv2.EnableBy(&semv2.Config{
		Version:     "1.0",
		TiDBVersion: "v8.4.0",
		RestrictedVariables: []semv2.VariableRestriction{
			{Name: vardef.TiDBColumnarStorageEnabled, Readonly: true, Hidden: true},
		},
	}))

	adminTk := testkit.NewTestKit(t, store)
	require.NoError(t, adminTk.Session().Auth(&auth.UserIdentity{
		Username: "sem_admin", Hostname: "%", AuthUsername: "sem_admin", AuthHostname: "%",
	}, nil, nil, nil))
	adminTk.MustExec(`SET GLOBAL tidb_columnar_storage_enabled = 'ON'`)

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
		Username: "sem_low", Hostname: "%", AuthUsername: "sem_low", AuthHostname: "%",
	}, nil, nil, nil))

	// Direct read of the hidden variable is denied with 1227.
	err := tk.ExecToErr(`SELECT @@GLOBAL.tidb_columnar_storage_enabled`)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")

	// Pre-evaluating the subquery used to read the hidden variable first and
	// surface 1411 (UUID_TO_BIN('x')) when it is ON, leaking its value through
	// the error channel. The privilege check must come first.
	err = tk.ExecToErr(`SELECT (SELECT IF(@@GLOBAL.tidb_columnar_storage_enabled = 1, UUID_TO_BIN('x'), 0))`)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the RESTRICTED_VARIABLES_ADMIN privilege(s) for this operation")

	// A privilege error raised while building/evaluating an INVOKER view body
	// must keep its original error (1227) instead of being wrapped as 1356.
	rootTk.MustExec(`CREATE DATABASE sem_view_db`)
	rootTk.MustExec(`CREATE SQL SECURITY INVOKER VIEW sem_view_db.v_inv_cluster AS SELECT (SELECT COUNT(*) FROM information_schema.cluster_info) AS x`)
	rootTk.MustExec(`GRANT SELECT ON sem_view_db.v_inv_cluster TO 'sem_low'@'%'`)
	err = tk.ExecToErr(`SELECT * FROM sem_view_db.v_inv_cluster`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrSpecificAccessDenied), "unexpected error: %v", err)
}

func TestAlterRangePrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE PLACEMENT POLICY p_range_priv FOLLOWERS=2`)
	t.Cleanup(func() {
		rootTk.MustExec(`ALTER RANGE global PLACEMENT POLICY = default`)
		rootTk.MustExec(`ALTER RANGE meta PLACEMENT POLICY = default`)
		rootTk.MustExec(`DROP PLACEMENT POLICY IF EXISTS p_range_priv`)
	})

	rootTk.MustExec(`CREATE USER 'range_no_priv'@'%'`)
	rootTk.MustExec(`CREATE USER 'range_placement_admin'@'%'`)
	rootTk.MustExec(`GRANT PLACEMENT_ADMIN ON *.* TO 'range_placement_admin'@'%'`)
	rootTk.MustExec(`CREATE USER 'range_super'@'%'`)
	rootTk.MustExec(`GRANT SUPER ON *.* TO 'range_super'@'%'`)

	noPrivTk := testkit.NewTestKit(t, store)
	require.NoError(t, noPrivTk.Session().Auth(&auth.UserIdentity{
		Username: "range_no_priv", Hostname: "%", AuthUsername: "range_no_priv", AuthHostname: "%",
	}, nil, nil, nil))
	for _, sql := range []string{
		`ALTER RANGE global PLACEMENT POLICY = 'p_range_priv'`,
		`ALTER RANGE global PLACEMENT POLICY = default`,
		`ALTER RANGE meta PLACEMENT POLICY = 'p_range_priv'`,
		`ALTER RANGE meta PLACEMENT POLICY = default`,
	} {
		err := noPrivTk.ExecToErr(sql)
		require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or PLACEMENT_ADMIN privilege(s) for this operation")
	}

	adminTk := testkit.NewTestKit(t, store)
	require.NoError(t, adminTk.Session().Auth(&auth.UserIdentity{
		Username: "range_placement_admin", Hostname: "%", AuthUsername: "range_placement_admin", AuthHostname: "%",
	}, nil, nil, nil))
	adminTk.MustExec(`ALTER RANGE global PLACEMENT POLICY = 'p_range_priv'`)
	adminTk.MustExec(`ALTER RANGE meta PLACEMENT POLICY = 'p_range_priv'`)
	adminTk.MustExec(`ALTER RANGE global PLACEMENT POLICY = default`)
	adminTk.MustExec(`ALTER RANGE meta PLACEMENT POLICY = default`)

	rootTk.MustExec(`REVOKE PLACEMENT_ADMIN ON *.* FROM 'range_placement_admin'@'%'`)
	err := adminTk.ExecToErr(`ALTER RANGE global PLACEMENT POLICY = 'p_range_priv'`)
	require.EqualError(t, err, "[planner:1227]Access denied; you need (at least one of) the SUPER or PLACEMENT_ADMIN privilege(s) for this operation")

	superTk := testkit.NewTestKit(t, store)
	require.NoError(t, superTk.Session().Auth(&auth.UserIdentity{
		Username: "range_super", Hostname: "%", AuthUsername: "range_super", AuthHostname: "%",
	}, nil, nil, nil))
	superTk.MustExec(`ALTER RANGE global PLACEMENT POLICY = 'p_range_priv'`)
	superTk.MustExec(`ALTER RANGE global PLACEMENT POLICY = default`)
}

func TestNormalObjectNameUsedByTemporaryTable(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec("create database tmp_name")
	rootTk.MustExec("create database tmp_name_src")
	rootTk.MustExec("use tmp_name")
	rootTk.MustExec("create table t (id int, v int)")
	rootTk.MustExec("insert into t values (1, 1)")
	rootTk.MustExec("create view v as select 1 as a")
	rootTk.MustExec("create sql security invoker view v_invoker as select * from t")
	rootTk.MustExec("create definer = 'root'@'%' view v_definer as select * from t")
	rootTk.MustExec("create sequence s")
	rootTk.MustExec("set tidb_mview_enable = on")
	rootTk.MustExec("create table base (id int, v int)")
	rootTk.MustExec("create materialized view log on base (id)")
	rootTk.MustExec("create table tmp_name_src.src (id int)")
	rootTk.MustExec("create user u_tmp_name, u_tmp_name_other")
	rootTk.MustExec("grant select on tmp_name.t to u_tmp_name_other")
	rootTk.MustExec("grant create temporary tables on tmp_name.* to u_tmp_name")
	rootTk.MustExec("grant select, show view on tmp_name.v_invoker to u_tmp_name")
	rootTk.MustExec("grant select on tmp_name.v_definer to u_tmp_name")
	rootTk.MustExec("grant alter, create, drop, insert on tmp_name_src.* to u_tmp_name")

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u_tmp_name", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("use tmp_name")

	// The privileges are checked again when the prepared statement is executed.
	rootTk.MustExec("grant select on tmp_name.t to u_tmp_name")
	tk.MustExec("prepare stmt_invoker from 'select * from v_invoker'")
	tk.MustQuery("execute stmt_invoker").Check(testkit.Rows("1 1"))
	tk.MustQuery("execute stmt_invoker").Check(testkit.Rows("1 1"))
	rootTk.MustExec("revoke select on tmp_name.t from u_tmp_name")

	// These statements work on normal tables, views and sequences. The results don't depend on whether there are
	// temporary tables with the same names.
	checkNormalObjects := func() {
		for _, sql := range []string{
			"revoke select on t from u_tmp_name_other",
			"grant select on t to u_tmp_name_other",
			"create view new_obj as select 1 as a",
			"create or replace view v as select 2 as a",
			"drop view v",
			"show create view v",
			"create sequence new_obj",
			"alter sequence s restart with 100",
			"drop sequence s",
			"show create sequence s",
			"create table new_obj (id int)",
			"recover table tmp_name.new_obj",
			"flashback table tmp_name.new_obj",
			"flashback table tmp_name.new_obj to new_obj1",
			"rename table tmp_name_src.src to new_obj",
			"rename table tmp_name_src.src to t, t to tmp_name_src.dst",
			"alter table tmp_name_src.src rename to new_obj",
			"alter table tmp_name_src.src add column c int, rename to new_obj",
			"show table t next_row_id",
			"show create materialized view log on base",
			"show materialized view log on base wait_purge",
			"execute stmt_invoker",
			"select * from v_invoker",
			"select (select count(*) from v_invoker)",
			"insert into t_tmp select * from v_invoker",
			"explain select * from v_invoker",
		} {
			err := tk.ExecToErr(sql)
			require.Error(t, err, sql)
			require.True(t, plannererrors.ErrTableaccessDenied.Equal(err) || plannererrors.ErrPrivilegeCheckFail.Equal(err) || plannererrors.ErrViewInvalid.Equal(err), "%s: %v", sql, err)
		}
		tk.MustQuery("select * from v_definer").Check(testkit.Rows("1 1"))
	}
	checkRenameTarget := func() {
		// Only the last new name is not in tmp_name_src.
		err := tk.ExecToErr("rename table tmp_name_src.src to tmp_name_src.src1, tmp_name_src.src1 to new_obj")
		require.ErrorContains(t, err, "CREATE command denied to user 'u_tmp_name'@'%' for table 'new_obj'")
	}
	tk.MustExec("create temporary table t_tmp (id int, v int)")
	checkNormalObjects()
	checkRenameTarget()
	for _, name := range []string{"t", "v", "s", "new_obj", "`$mlog$base`"} {
		tk.MustExec("create temporary table " + name + " (id int, v int)")
	}
	checkNormalObjects()
	checkRenameTarget()
	rootTk.MustQuery("select table_name, table_priv from mysql.tables_priv where user = 'u_tmp_name_other'").Check(testkit.Rows("t Select"))
	rootTk.MustQuery("select * from v").Check(testkit.Rows("1"))
	rootTk.MustQuery("select nextval(s)").Check(testkit.Rows("1"))

	// These statements work on the temporary tables.
	for _, sql := range []string{
		"insert into t values (2, 2)",
		"replace into t values (3, 3)",
		"update t set v = 20 where id = 2",
		"delete from t where id = 3",
		"with cte as (select * from t) select * from cte",
		"(select * from t) union all (select * from v)",
		"select * from t for update",
		"select (select v from t)",
		"set @a = (select v from t)",
		"do (select v from t)",
		"explain select * from t",
		"explain analyze select * from t",
		"trace select * from t",
		"show create table t",
		"show placement for table t",
		"show tables where 1 in (select id from t)",
		"show index from t where 1 in (select id from t)",
		"analyze table t",
		"prepare stmt from 'select * from t where id = ?'",
		"set @id = 2",
		"execute stmt using @id",
		"truncate table t",
		"drop table t",
	} {
		rs, err := tk.Exec(sql)
		require.NoError(t, err, sql)
		if rs != nil {
			tk.ResultSetToResult(rs, sql)
		}
	}
	// DDL statements don't support temporary tables.
	for _, sql := range []string{
		"alter table v add column c int",
		"create index idx on v(id)",
		"drop index idx on v",
	} {
		tk.MustGetErrCode(sql, errno.ErrUnsupportedDDLOperation)
	}

	// The temporary table can't be exchanged, but the statement still commits the transaction as other DDL statements.
	rootTk.MustExec("create table tmp_name_src.p (id int, v int) partition by range (id) (partition p0 values less than (10))")
	rootTk.MustExec("create table tmp_name_src.log (id int)")
	tk.MustExec("begin")
	tk.MustExec("insert into tmp_name_src.log values (1)")
	tk.MustGetErrCode("alter table tmp_name_src.p exchange partition p0 with table v", errno.ErrPartitionExchangeTempTable)
	tk.MustExec("rollback")
	rootTk.MustQuery("select * from tmp_name_src.log").Check(testkit.Rows("1"))

	// The expressions in the administration statements can read the temporary tables.
	rootTk.MustExec("grant super, config on *.* to u_tmp_name")
	tk.MustExec("admin show ddl jobs where job_id = (select max(id) from v)")
	err := tk.ExecToErr("admin show ddl jobs where job_id = (select max(id) from tmp_name_src.p)")
	require.True(t, plannererrors.ErrColumnaccessDenied.Equal(err), "%v", err)
	// The privileges are checked before the type of the component.
	require.ErrorContains(t, tk.ExecToErr("set config tidb `log.level` = (select max(id) from v)"), "TiDB doesn't support to change configs online")
	err = tk.ExecToErr("set config tidb `log.level` = (select max(id) from tmp_name_src.p)")
	require.True(t, plannererrors.ErrColumnaccessDenied.Equal(err), "%v", err)

	// The sequence is shown even if there is a temporary table with the same name.
	rootTk.MustExec("create temporary table s (id int)")
	rs, err := rootTk.Exec("show create sequence s")
	require.NoError(t, err)
	require.Equal(t, "Sequence", rs.Fields()[0].ColumnAsName.O)
	require.Equal(t, "Create Sequence", rs.Fields()[1].ColumnAsName.O)
	require.NoError(t, rs.Close())
}

func TestSelectForUpdateFastPlanPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)
	rootTk.MustExec(`CREATE DATABASE lock_priv_db`)
	rootTk.MustExec(`CREATE TABLE lock_priv_db.t (id INT PRIMARY KEY, u INT UNIQUE, v INT)`)
	rootTk.MustExec(`INSERT INTO lock_priv_db.t VALUES (1, 10, 100), (2, 20, 200)`)

	rootTk.MustExec(`CREATE USER 'lock_ro'@'%'`)
	rootTk.MustExec(`GRANT SELECT ON lock_priv_db.t TO 'lock_ro'@'%'`)
	rootTk.MustExec(`CREATE USER 'lock_upd'@'%'`)
	rootTk.MustExec(`GRANT SELECT, UPDATE ON lock_priv_db.t TO 'lock_upd'@'%'`)
	rootTk.MustExec(`CREATE USER 'lock_del'@'%'`)
	rootTk.MustExec(`GRANT SELECT, DELETE ON lock_priv_db.t TO 'lock_del'@'%'`)
	rootTk.MustExec(`CREATE USER 'lock_tbl'@'%'`)
	rootTk.MustExec(`GRANT SELECT, LOCK TABLES ON lock_priv_db.* TO 'lock_tbl'@'%'`)

	roTk := testkit.NewTestKit(t, store)
	require.NoError(t, roTk.Session().Auth(&auth.UserIdentity{
		Username: "lock_ro", Hostname: "%", AuthUsername: "lock_ro", AuthHostname: "%",
	}, nil, nil, nil))

	// Plain PointGet and BatchPointGet SELECT remain allowed with SELECT privilege only.
	roTk.MustQuery(`SELECT id, u, v FROM lock_priv_db.t WHERE id = 1`).Check(testkit.Rows("1 10 100"))
	roTk.MustQuery(`SELECT id, u, v FROM lock_priv_db.t WHERE id IN (1, 2)`).Sort().Check(testkit.Rows("1 10 100", "2 20 200"))

	// Locking reads on PointGet, BatchPointGet, and TableDual fast paths require UPDATE, DELETE, or LOCK TABLES.
	lockingQueries := []string{
		`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE`,
		`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE NOWAIT`,
		`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE WAIT 1`,
		`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE OF t`,
		`SELECT * FROM lock_priv_db.t WHERE u = 10 FOR UPDATE`,
		`SELECT * FROM lock_priv_db.t WHERE id IN (1, 2) FOR UPDATE`,
		`SELECT * FROM lock_priv_db.t WHERE u IN (10, 20) FOR UPDATE`,
		`SELECT * FROM lock_priv_db.t WHERE id = 9999999999 FOR UPDATE`,
	}
	for _, sql := range lockingQueries {
		err := roTk.ExecToErr(sql)
		require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "sql=%s err=%v", sql, err)
		require.Contains(t, err.Error(), "SELECT with locking clause", "sql=%s", sql)
	}

	// Non-promoted FOR SHARE requires SELECT only; promoted FOR SHARE requires locking privileges.
	roTk.MustExec(`SET @@tidb_enable_noop_functions = 1`)
	roTk.MustQuery(`SELECT id, u, v FROM lock_priv_db.t WHERE id = 1 FOR SHARE`).Check(testkit.Rows("1 10 100"))
	roTk.MustExec(`SET @@tidb_enable_shared_lock_promotion = 1`)
	for _, sql := range []string{
		`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR SHARE`,
		`SELECT * FROM lock_priv_db.t WHERE id IN (1, 2) FOR SHARE`,
	} {
		err := roTk.ExecToErr(sql)
		require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "sql=%s err=%v", sql, err)
		require.Contains(t, err.Error(), "SELECT with locking clause", "sql=%s", sql)
	}
	roTk.MustExec(`SET @@tidb_enable_shared_lock_promotion = 0`)
	roTk.MustExec(`SET @@tidb_enable_noop_functions = 0`)

	roTk.MustExec(`BEGIN`)
	err := roTk.ExecToErr(`SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE`)
	require.True(t, terror.ErrorEqual(err, plannererrors.ErrTableaccessDenied), "err=%v", err)
	roTk.MustExec(`ROLLBACK`)

	// Users with UPDATE, DELETE, or LOCK TABLES succeed and keep using PointGet / BatchPointGet.
	for _, user := range []string{"lock_upd", "lock_del", "lock_tbl"} {
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{
			Username: user, Hostname: "%", AuthUsername: user, AuthHostname: "%",
		}, nil, nil, nil))
		tk.MustQuery(`SELECT id, u, v FROM lock_priv_db.t WHERE id = 1 FOR UPDATE`).Check(testkit.Rows("1 10 100"))
		tk.MustQuery(`SELECT id, u, v FROM lock_priv_db.t WHERE id IN (1, 2) FOR UPDATE`).Sort().Check(testkit.Rows("1 10 100", "2 20 200"))
		tk.MustQuery(`EXPLAIN FORMAT='brief' SELECT * FROM lock_priv_db.t WHERE id = 1 FOR UPDATE`).CheckContain("Point_Get")
		tk.MustQuery(`EXPLAIN FORMAT='brief' SELECT * FROM lock_priv_db.t WHERE id IN (1, 2) FOR UPDATE`).CheckContain("Batch_Point_Get")
	}
}

func TestMalformedHashingPasswordAuth(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	rootTk := testkit.NewTestKit(t, store)

	validSalt := "01234567890123456789"
	validDigest := strings.Repeat("a", 43)
	validPayload := validSalt + validDigest

	malformedHashes := []struct {
		name string
		hash string
	}{
		{"non_dollar_70", strings.Repeat("x", 58) + "$A$005$12345"},
		{"rounds_zero_70", "$A$000$" + validPayload},
		{"rounds_neg_70", "$A$-01$" + validPayload},
		{"rounds_plus_70", "$A$+05$" + validPayload},
		{"digest_type_B_70", "$B$005$" + validPayload},
		{"salt_short", "$A$005$short"},
		{"rounds_overflow", "$A$7FFFFFFFFFFFFFFF$" + validPayload},
	}

	insertUser := func(user, plugin, hash string) {
		rootTk.MustExec(
			"INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ('%', ?, ?, ?)",
			user, hash, plugin,
		)
	}
	insertUserHex := func(user, plugin, hashHex string) {
		rootTk.MustExec(
			"INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ('%', ?, UNHEX(?), ?)",
			user, hashHex, plugin,
		)
	}

	for _, p := range []struct {
		tag    string
		plugin string
	}{
		{"sha2", mysql.AuthCachingSha2Password},
		{"sm3", mysql.AuthTiDBSM3Password},
	} {
		for _, tc := range malformedHashes {
			insertUser(fmt.Sprintf("bad_%s_%s", p.tag, tc.name), p.plugin, tc.hash)
		}
		insertUser(fmt.Sprintf("empty_%s", p.tag), p.plugin, "")
		insertUser(fmt.Sprintf("fff_%s", p.tag), p.plugin, "$A$FFF$"+validPayload)
		rootTk.MustExec(
			"INSERT INTO mysql.user (Host, User, authentication_string, plugin, user_attributes) VALUES ('%', ?, '', ?, ?)",
			fmt.Sprintf("badsec_%s", p.tag),
			p.plugin,
			fmt.Sprintf(`{"additional_password": "$A$000$%s"}`, validPayload),
		)
	}
	insertUserHex("ok_sha2_005", mysql.AuthCachingSha2Password, "24412430303524031A69251C34295C4B35167C7F1E5A7B63091349503974624D34504B5A424679354856336868686F52485A736E4A733368786E427575516C73446469496537")
	insertUserHex("ok_sha2_00a", mysql.AuthCachingSha2Password, "24412430304124486E7F14660B5C7E5F0F5F4173051401605F4F1A73486F7A515950515A756B4730346F3875347154467470763061733772574C414235573473436531594C43")
	insertUser("ok_sha2_001", mysql.AuthCachingSha2Password, "$A$001$01234567890123456789DNqfbUS3KF2i3eAp7mzNRoCNpPERpdYQN3rQulIHZjA")
	insertUserHex("ok_sm3_005", mysql.AuthTiDBSM3Password, "24412430303524031a69251c34295c4b35167c7f1e5a7b63091349536c72627066426a635061762e556e6c63533159414d7762317261324a5a3047756b4244664177434e3043")
	insertUser("ok_sm3_001", mysql.AuthTiDBSM3Password, "$A$001$01234567890123456789QIhtDy6HqozOF2YkdnqZmKm/FimFA/YwhDlrZIhTh8/")
	insertUser("ok_native", mysql.AuthNativePassword, auth.EncodePassword("nativepwd"))

	rootTk.MustExec("FLUSH PRIVILEGES")

	tk := testkit.NewTestKit(t, store)
	pm := privilege.GetPrivilegeManager(tk.Session()).(*privileges.UserPrivileges)
	sctx := tk.Session().(sessionctx.Context)
	ctx := context.Background()

	for _, p := range []struct {
		tag    string
		plugin string
	}{
		{"sha2", mysql.AuthCachingSha2Password},
		{"sm3", mysql.AuthTiDBSM3Password},
	} {
		for _, tc := range malformedHashes {
			user := fmt.Sprintf("bad_%s_%s", p.tag, tc.name)
			_, err := pm.GetAuthPluginForConnection(ctx, user, "%")
			require.Error(t, err, "user=%s", user)
			_, err = pm.GetUserResources(user, "%")
			require.Error(t, err, "user=%s", user)
			require.NotPanics(t, func() {
				_, err = pm.ConnectionVerification(&auth.UserIdentity{Username: user, Hostname: "%"}, user, "%", []byte("foobar"), nil, sctx.GetSessionVars(), nil)
			})
			require.True(t, terror.ErrorEqual(err, privileges.ErrAccessDenied), "user=%s err=%v", user, err)
		}

		// Empty primary password remains valid.
		emptyUser := fmt.Sprintf("empty_%s", p.tag)
		gotPlugin, err := pm.GetAuthPluginForConnection(ctx, emptyUser, "%")
		require.NoError(t, err)
		require.Equal(t, "", gotPlugin)
		_, err = pm.GetUserResources(emptyUser, "%")
		require.NoError(t, err)
		_, err = pm.ConnectionVerification(&auth.UserIdentity{Username: emptyUser, Hostname: "%"}, emptyUser, "%", nil, nil, sctx.GetSessionVars(), nil)
		require.NoError(t, err)

		// $A$FFF$ passes metadata validation; skip ConnectionVerification to avoid 4,095,000 rounds in unit tests.
		fffUser := fmt.Sprintf("fff_%s", p.tag)
		gotPlugin, err = pm.GetAuthPluginForConnection(ctx, fffUser, "%")
		require.NoError(t, err)
		require.Equal(t, p.plugin, gotPlugin)
		_, err = pm.GetUserResources(fffUser, "%")
		require.NoError(t, err)

		// Empty primary with malformed secondary additional_password must fail without panicking.
		badSecUser := fmt.Sprintf("badsec_%s", p.tag)
		require.NotPanics(t, func() {
			_, err = pm.ConnectionVerification(&auth.UserIdentity{Username: badSecUser, Hostname: "%"}, badSecUser, "%", []byte("foobar"), nil, sctx.GetSessionVars(), nil)
		})
		require.True(t, terror.ErrorEqual(err, privileges.ErrAccessDenied), "user=%s err=%v", badSecUser, err)
	}

	// Valid hashing-plugin accounts authenticate normally.
	for _, tc := range []struct {
		user     string
		plugin   string
		password string
	}{
		{"ok_sha2_005", mysql.AuthCachingSha2Password, "foobar"},
		{"ok_sha2_00a", mysql.AuthCachingSha2Password, "test123"},
		{"ok_sha2_001", mysql.AuthCachingSha2Password, ""},
		{"ok_sm3_005", mysql.AuthTiDBSM3Password, "foobar"},
		{"ok_sm3_001", mysql.AuthTiDBSM3Password, ""},
	} {
		gotPlugin, err := pm.GetAuthPluginForConnection(ctx, tc.user, "%")
		require.NoError(t, err, "user=%s", tc.user)
		require.Equal(t, tc.plugin, gotPlugin, "user=%s", tc.user)
		_, err = pm.GetUserResources(tc.user, "%")
		require.NoError(t, err, "user=%s", tc.user)
		_, err = pm.ConnectionVerification(&auth.UserIdentity{Username: tc.user, Hostname: "%"}, tc.user, "%", []byte(tc.password), nil, sctx.GetSessionVars(), nil)
		require.NoError(t, err, "user=%s", tc.user)
	}

	// Valid mysql_native_password keeps existing behavior.
	gotPlugin, err := pm.GetAuthPluginForConnection(ctx, "ok_native", "%")
	require.NoError(t, err)
	require.Equal(t, mysql.AuthNativePassword, gotPlugin)
	_, err = pm.GetUserResources("ok_native", "%")
	require.NoError(t, err)
	nativeSalt := []byte("01234567890123456789")
	stage1 := auth.Sha1Hash([]byte("nativepwd"))
	stage2 := auth.Sha1Hash(stage1)
	scramble := auth.Sha1Hash(append(append([]byte(nil), nativeSalt...), stage2...))
	for i := range scramble {
		scramble[i] ^= stage1[i]
	}
	_, err = pm.ConnectionVerification(&auth.UserIdentity{Username: "ok_native", Hostname: "%"}, "ok_native", "%", scramble, nativeSalt, sctx.GetSessionVars(), nil)
	require.NoError(t, err)
}

func TestSelectColumnPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost'`)
	tk.MustExec(`DROP TABLE IF EXISTS test.t1, test.t2, test.t3;`)
	tk.MustExec(`CREATE TABLE test.t1 (a int, b int);`)
	tk.MustExec(`CREATE TABLE test.t2 (a int, c int);`)
	tk.MustExec(`CREATE TABLE test.t3 (a int, d int);`)
	tk.MustExec(`CREATE TABLE test.t4 (a int, b int);`)
	tk.MustExec(`INSERT INTO test.t1 VALUES (1, 2);`)
	tk.MustExec(`INSERT INTO test.t2 VALUES (1, 3);`)
	tk.MustExec(`INSERT INTO test.t3 VALUES (1, 4);`)

	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)
	tk.MustExec(`GRANT SELECT(a) ON test.t1 TO 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(c) ON test.t2 TO 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a, d) ON test.t3 TO 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.t4 TO 'testuser'@'localhost';`)

	/* single column field */
	userTk.MustQuery(`SELECT a FROM test.t1`).Check(testkit.Rows(`1`))
	userTk.MustQuery(`SELECT c FROM test.t2`).Check(testkit.Rows(`3`))
	userTk.MustExec(`SET @res = (SELECT a FROM test.t1)`)
	userTk.MustExec(`DO (SELECT a FROM test.t1)`)
	userTk.MustGetErrCode(`SELECT b FROM test.t1`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SET @res = (SELECT b FROM test.t1)`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`DO (SELECT b FROM test.t1)`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT a FROM test.t2`, errno.ErrColumnaccessDenied)
	/* column accessed in WHERE clause */
	userTk.MustGetErrCode(`SELECT a FROM test.t1 WHERE b = 2`, errno.ErrColumnaccessDenied)
	/* column accessed in join */
	userTk.MustQuery(`SELECT test.t1.a, test.t2.c FROM test.t1, test.t2`).Check(testkit.Rows(`1 3`))
	userTk.MustQuery(`SELECT test.t1.a, test.t2.c FROM test.t1, test.t2 WHERE test.t1.a = test.t2.c`).Check(testkit.Rows())
	/* column accessed in wildcard */
	userTk.MustGetErrCode(`SELECT * FROM test.t1`, errno.ErrTableaccessDenied)
	userTk.MustGetErrCode(`SELECT * FROM test.t2`, errno.ErrTableaccessDenied)
	/* column accessed in function */
	userTk.MustQuery(`SELECT count(test.t1.a) FROM test.t1`).Check(testkit.Rows(`1`))
	userTk.MustGetErrCode(`SELECT count(test.t1.b) FROM test.t1`, errno.ErrColumnaccessDenied)
	/* column accessed in GROUP BY */
	userTk.MustGetErrCode(`SELECT COUNT(*) FROM test.t1 GROUP BY b`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT a FROM test.t1 GROUP BY a, b`, errno.ErrColumnaccessDenied)
	userTk.MustQuery(`SELECT COUNT(*) FROM test.t1 GROUP BY a`).Check(testkit.Rows(`1`))
	// The query below compatible with MySQL. Select all fields using wildcard (*) in TiDB requires SELECT privilege in table-level,
	// OR, SELECT privilege in column-level for all columns.
	userTk.MustQuery(`SELECT * FROM test.t3`).Check(testkit.Rows(`1 4`))

	/* test `Select` column privilege in clause */
	userTk.MustGetErrCode(`SELECT test.t1.a FROM test.t1 JOIN test.t2 USING (a)`, errno.ErrColumnaccessDenied)
	// `Select` column privilege in ON and ORDER BY clause is needed
	userTk.MustGetErrCode(`SELECT a FROM test.t1 NATURAL JOIN test.t4`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT test.t1.a FROM test.t1 JOIN test.t2 ON test.t1.a = test.t2.a`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT test.t2.c FROM test.t2 ORDER BY a`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(a) ON test.t2 TO 'testuser'@'localhost';`)
	userTk.MustExec(`SELECT test.t1.a FROM test.t1 JOIN test.t2 USING (a)`)
	userTk.MustExec(`SELECT test.t1.a FROM test.t1 JOIN test.t2 ON test.t1.a = test.t2.a`)
	userTk.MustExec(`SELECT test.t2.c FROM test.t2 ORDER BY a`)
	// HAVING and GROUP BY clauses also require `Select` column privilege
	tk.MustExec(`ALTER TABLE test.t1 ADD COLUMN c int`)
	userTk.MustGetErrCode(`SELECT SUM(test.t1.a) FROM test.t1 GROUP BY test.t1.b HAVING count(test.t1.c) > 0`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(b) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`SET @res = (SELECT b FROM test.t1)`)
	userTk.MustExec(`DO (SELECT b FROM test.t1)`)
	userTk.MustGetErrCode(`SELECT SUM(test.t1.a) FROM test.t1 GROUP BY test.t1.b HAVING count(test.t1.c) > 0`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(b) ON test.t4 TO 'testuser'@'localhost';`)
	userTk.MustExec(`SELECT a FROM test.t1 NATURAL JOIN test.t4`)
	tk.MustExec(`GRANT SELECT(c) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`SELECT SUM(test.t1.a) FROM test.t1 GROUP BY test.t1.b HAVING count(test.t1.c) > 0`)

	// A column named `*` is an ordinary column, not "any column".
	tk.MustExec("CREATE TABLE test.star (a int, `*` int)")
	tk.MustExec("INSERT INTO test.star VALUES (1, 42)")
	tk.MustExec(`GRANT SELECT(a), UPDATE(a) ON test.star TO 'testuser'@'localhost'`)
	userTk.MustQuery("SELECT COUNT(*) FROM test.star").Check(testkit.Rows("1"))
	userTk.MustGetErrCode("SELECT `*` FROM test.star", errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode("UPDATE test.star SET `*` = 0", errno.ErrColumnaccessDenied)
	tk.MustExec("GRANT SELECT(`*`) ON test.star TO 'testuser'@'localhost'")
	userTk.MustQuery("SELECT `*` FROM test.star").Check(testkit.Rows("42"))

	// Only the column grants of the account matched at login apply.
	tk.MustExec("CREATE TABLE test.hosts (a int, b int)")
	tk.MustExec("INSERT INTO test.hosts VALUES (1, 2)")
	tk.MustExec("CREATE USER 'hostu'@'%', 'hostu'@'127.0.0.1'")
	tk.MustExec("GRANT SELECT(a) ON test.hosts TO 'hostu'@'%'")
	tk.MustExec("GRANT SELECT(b) ON test.hosts TO 'hostu'@'127.0.0.1'")
	localTk := testkit.NewTestKit(t, store)
	require.NoError(t, localTk.Session().Auth(&auth.UserIdentity{Username: "hostu", Hostname: "127.0.0.1"}, nil, nil, nil))
	localTk.MustQuery("SELECT CURRENT_USER()").Check(testkit.Rows("hostu@127.0.0.1"))
	localTk.MustQuery("SELECT b FROM test.hosts").Check(testkit.Rows("2"))
	localTk.MustGetErrCode("SELECT a FROM test.hosts", errno.ErrColumnaccessDenied)
	remoteTk := testkit.NewTestKit(t, store)
	require.NoError(t, remoteTk.Session().Auth(&auth.UserIdentity{Username: "hostu", Hostname: "10.0.0.1"}, nil, nil, nil))
	remoteTk.MustQuery("SELECT CURRENT_USER()").Check(testkit.Rows("hostu@%"))
	remoteTk.MustQuery("SELECT a FROM test.hosts").Check(testkit.Rows("1"))
	remoteTk.MustGetErrCode("SELECT b FROM test.hosts", errno.ErrColumnaccessDenied)
	// The marker for "any column" can never be the name of a real column.
	require.Greater(t, utf8.RuneCountInString(privilege.AnyColumn), mysql.MaxColumnNameLength)
	tk.MustGetErrCode(fmt.Sprintf("CREATE TABLE test.marker (`%s` int)", privilege.AnyColumn), errno.ErrTooLongIdent)
	tk.MustGetErrCode(fmt.Sprintf("ALTER TABLE test.star ADD COLUMN `%s` int", privilege.AnyColumn), errno.ErrTooLongIdent)
}

func TestSelectColumnPrivilegeInSubqueryAndCTE(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost'`)
	tk.MustExec(`DROP TABLE IF EXISTS test.t1, test.t2;`)
	tk.MustExec(`CREATE TABLE test.t1 (a int, b int);`)
	tk.MustExec(`CREATE TABLE test.t2 (a int, b int);`)
	tk.MustExec(`INSERT INTO test.t1 VALUES (1, 2);`)
	tk.MustExec(`INSERT INTO test.t2 VALUES (1, 3);`)

	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)
	tk.MustExec(`GRANT SELECT(a) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`use test;`)

	/* Subquery */
	subQueryInHaving := `SELECT b, COUNT(*) AS counts
		FROM t1 GROUP BY b HAVING
    COUNT(*) > (SELECT AVG(a) FROM (SELECT COUNT(*) AS a FROM t1 GROUP BY b) AS counts);`
	userTk.MustQuery(`select a from t1 where a in (select a from t1);`).Check(testkit.Rows(`1`))
	userTk.MustGetErrCode(`select a from t1 where a in (select a from t2);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where exists (select a from t2);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where b = (select a from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where a = (select b from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where b in (select a from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where b > any(select a from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where b > all(select a from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`select a from t1 where b = 1 and exists (select a from t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT (SELECT a FROM t2) FROM t1;`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT b FROM t2	WHERE a = (SELECT MAX(a) FROM t1);`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT count(*) FROM test.t2;`, errno.ErrTableaccessDenied)
	userTk.MustGetErrCode(`SELECT (SELECT count(*) FROM test.t2);`, errno.ErrTableaccessDenied)
	userTk.MustExec("SELECT count(*) FROM test.t1;")
	userTk.MustExec("SELECT (SELECT count(*) FROM test.t1);")
	// Reading a table without referencing any of its columns still requires
	// SELECT on the table or on at least one of its columns.
	userTk.MustQuery("SELECT 1 FROM t1").Check(testkit.Rows("1"))
	userTk.MustGetErrCode("SELECT 1 FROM t2", errno.ErrTableaccessDenied)
	userTk.MustGetErrCode("SELECT 1 FROM t1 JOIN t2", errno.ErrTableaccessDenied)
	userTk.MustGetErrCode("SELECT t1.a FROM t1, t2", errno.ErrTableaccessDenied)
	userTk.MustGetErrCode("SELECT a FROM t1 WHERE EXISTS (SELECT 1 FROM t2)", errno.ErrTableaccessDenied)
	userTk.MustGetErrCode("WITH cte AS (SELECT 1 FROM t2) SELECT * FROM cte", errno.ErrTableaccessDenied)
	// The target table of DELETE needs no SELECT, but columns read in the
	// join condition do.
	tk.MustExec("GRANT DELETE ON test.t1 TO 'testuser'@'localhost'")
	userTk.MustGetErrCode("DELETE t1 FROM t1 JOIN t2 ON t1.a = t2.b", errno.ErrColumnaccessDenied)
	userTk.MustExec("DELETE FROM t1 WHERE a = 0")
	// Joined tables that are only read require SELECT even when none of
	// their columns is referenced.
	userTk.MustGetErrCode("DELETE t1 FROM t1 JOIN t2 ON TRUE WHERE t1.a = 0", errno.ErrTableaccessDenied)
	userTk.MustGetErrCode("DELETE FROM t1 USING t1 JOIN t2 WHERE t1.a = 0", errno.ErrTableaccessDenied)
	userTk.MustExec("DELETE x FROM t1 AS x JOIN t1 AS y ON TRUE WHERE x.a = 0")
	// DEFAULT(col) reads the definition of col.
	userTk.MustGetErrCode("SELECT a, DEFAULT(b) FROM t1", errno.ErrColumnaccessDenied)
	userTk.MustQuery("SELECT a, DEFAULT(a) FROM t1").Check(testkit.Rows("1 <nil>"))
	// The ON condition of a LATERAL join is checked like that of other joins.
	userTk.MustGetErrCode("SELECT t1.a FROM t1 JOIN LATERAL (SELECT t1.a) AS d ON t1.b = 2", errno.ErrColumnaccessDenied)
	userTk.MustQuery("SELECT t1.a FROM t1 JOIN LATERAL (SELECT t1.a AS c) AS d ON d.c = 1").Check(testkit.Rows("1"))

	/* CTE */
	userTk.MustGetErrCode(`WITH CTE AS (SELECT b from t1) SELECT * FROM cte t;`, errno.ErrColumnaccessDenied)
	userTk.MustQuery(`WITH CTE AS (SELECT a from t1) SELECT * FROM cte t;`).Check(testkit.Rows(`1`))
	userTk.MustQuery(`WITH CTE AS (SELECT 1) SELECT * FROM cte;`).Check(testkit.Rows(`1`))
	userTk.MustQuery(`WITH recursive cte as (select 1 as a union select a + 1 from cte where a < 3) select * from cte;`).Check(testkit.Rows(`1`, `2`, `3`))
	userTk.MustQuery(`with cte1 as (with cte2 as (select 1) select * from cte2) select * from cte1;`).Check(testkit.Rows(`1`))
	userTk.MustQuery(`with cte1 as (with cte2 as (SELECT a from t1) select * from cte2) select * from cte1;`).Check(testkit.Rows(`1`))
	userTk.MustGetErrCode(`with cte1 as (with cte2 as (SELECT b from t1) select * from cte2) select * from cte1;`, errno.ErrColumnaccessDenied)
	// A CTE over a table in another database is checked against its source.
	tk.MustExec(`CREATE DATABASE ctedb`)
	tk.MustExec(`CREATE TABLE ctedb.t (a int, b int)`)
	tk.MustExec(`INSERT INTO ctedb.t VALUES (5, 6)`)
	tk.MustExec(`GRANT SELECT(a) ON ctedb.t TO 'testuser'@'localhost'`)
	userTk.MustQuery(`WITH c AS (SELECT a FROM ctedb.t) SELECT a FROM c`).Check(testkit.Rows(`5`))
	userTk.MustQuery(`WITH c AS (SELECT a FROM ctedb.t) SELECT x.a FROM c AS x ORDER BY x.a`).Check(testkit.Rows(`5`))
	userTk.MustQuery(`WITH c AS (SELECT a FROM (SELECT a FROM ctedb.t) d) SELECT COUNT(*) FROM c`).Check(testkit.Rows(`1`))
	userTk.MustQuery(`WITH c AS (SELECT a FROM ctedb.t) SELECT c1.a FROM c AS c1, c AS c2`).Check(testkit.Rows(`5`))
	userTk.MustGetErrCode(`WITH c AS (SELECT b FROM ctedb.t) SELECT b FROM c`, errno.ErrColumnaccessDenied)

	userTk.MustGetErrCode(subQueryInHaving, errno.ErrColumnaccessDenied)
	tk.MustExec("GRANT SELECT(b) ON test.t1 TO 'testuser'@'localhost';")
	userTk.MustQuery(subQueryInHaving)
}

func TestInsertColumnPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost'`)
	tk.MustExec(`DROP TABLE IF EXISTS test.t1;`)
	tk.MustExec(`CREATE TABLE test.t1 (a int, b int);`)
	tk.MustExec(`CREATE TABLE test.t2 (a int, b int);`)

	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)
	tk.MustExec(`GRANT INSERT(a) ON test.t1 TO 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.t2 TO 'testuser'@'localhost';`)

	userTk.MustExec(`INSERT INTO test.t1(a) VALUES (1);`)
	userTk.MustGetErrCode(`INSERT INTO test.t1(b) VALUES (1)`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`INSERT INTO test.t1 VALUES (1, 2)`, errno.ErrTableaccessDenied)
	userTk.MustExec(`INSERT INTO test.t1 SET a = 2;`)
	userTk.MustGetErrCode(`INSERT INTO test.t1 SET b = 1`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`INSERT INTO test.t1 SET a = 1, b = 2;`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT INSERT(b) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`INSERT INTO test.t1 SET a = 1, b = 2;`)
	userTk.MustExec(`INSERT INTO test.t1 VALUES (1,2);`)
	// FIXME(cbc): for tidb, the parser will treat `INSERT INTO test.t1 SET a = 1, b = a * 2;` the same
	// 	as `INSERT INTO test.t1 VALUES (1,2)`, so it does NOT require SELECT privilege of `a`
	// userTk.MustGetErrCode(`INSERT INTO test.t1 SET a = 1, b = a * 2;`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(a) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`INSERT INTO test.t1 SET a = 1, b = a * 2;`)
	// DEFAULT(col) reads the definition of col.
	userTk.MustGetErrCode(`INSERT INTO test.t1(a) VALUES (DEFAULT(b));`, errno.ErrColumnaccessDenied)
	userTk.MustExec(`INSERT INTO test.t1(a) VALUES (DEFAULT(a));`)

	userTk.MustExec(`INSERT INTO test.t1(a) SELECT a FROM test.t2;`)
	userTk.MustGetErrCode(`INSERT INTO test.t1(a) SELECT b FROM test.t2;`, errno.ErrColumnaccessDenied)
	// Scalar subqueries in VALUES and SET are checked as well.
	userTk.MustExec(`INSERT INTO test.t1(a) VALUES ((SELECT a FROM test.t2 LIMIT 1));`)
	userTk.MustGetErrCode(`INSERT INTO test.t1(a) VALUES ((SELECT b FROM test.t2 LIMIT 1));`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`INSERT INTO test.t1 SET a = (SELECT b FROM test.t2 LIMIT 1);`, errno.ErrColumnaccessDenied)

	// A generated column's generation expression is evaluated internally from the
	// incoming row; INSERT must not require SELECT on the columns it references.
	tk.MustExec(`DROP TABLE IF EXISTS test.g;`)
	tk.MustExec(`CREATE TABLE test.g (a int, b int AS (a + 1));`)
	tk.MustExec(`GRANT INSERT(a) ON test.g TO 'testuser'@'localhost';`)
	userTk.MustExec(`INSERT INTO test.g(a) VALUES (1);`)
	userTk.MustExec(`INSERT INTO test.g SET a = 2;`)

	// The right-hand side of ON DUPLICATE KEY UPDATE reads the existing row, so
	// the columns it references require SELECT. Otherwise a user could copy an
	// unreadable column into a readable one.
	tk.MustExec(`DROP TABLE IF EXISTS test.od;`)
	tk.MustExec(`CREATE TABLE test.od (id int PRIMARY KEY, a int, secret int);`)
	tk.MustExec(`INSERT INTO test.od VALUES (1, 0, 42);`)
	tk.MustExec(`GRANT INSERT(id, a), UPDATE(a), SELECT(a) ON test.od TO 'testuser'@'localhost';`)
	userTk.MustGetErrCode(`INSERT INTO test.od(id, a) VALUES (1, 0) ON DUPLICATE KEY UPDATE a = secret;`, errno.ErrColumnaccessDenied)
	tk.MustQuery(`SELECT a FROM test.od`).Check(testkit.Rows(`0`))
	// Reading a column the user can SELECT, or the incoming VALUES(), is allowed.
	userTk.MustExec(`INSERT INTO test.od(id, a) VALUES (1, 5) ON DUPLICATE KEY UPDATE a = a + 1;`)
	userTk.MustExec(`INSERT INTO test.od(id, a) VALUES (1, 7) ON DUPLICATE KEY UPDATE a = VALUES(a);`)
	tk.MustQuery(`SELECT a FROM test.od`).Check(testkit.Rows(`7`))
	// A bare DEFAULT in ON DUPLICATE KEY UPDATE reads nothing.
	tk.MustExec(`CREATE TABLE test.od2 (id int PRIMARY KEY, a int DEFAULT 3, secret int);`)
	tk.MustExec(`INSERT INTO test.od2 VALUES (1, 0, 42);`)
	tk.MustExec(`GRANT INSERT(id, a), UPDATE(a) ON test.od2 TO 'testuser'@'localhost';`)
	userTk.MustExec(`INSERT INTO test.od2(id, a) VALUES (1, 5) ON DUPLICATE KEY UPDATE a = DEFAULT;`)
	tk.MustQuery(`SELECT a FROM test.od2`).Check(testkit.Rows(`3`))
	userTk.MustExec(`SET @@tidb_enable_prepared_plan_cache = 0`)
	userTk.MustExec(`PREPARE od2_stmt FROM 'INSERT INTO test.od2(id, a) VALUES (1, 5) ON DUPLICATE KEY UPDATE a = DEFAULT'`)
	userTk.MustExec(`EXECUTE od2_stmt`)
	userTk.MustExec(`EXECUTE od2_stmt`)
	userTk.MustGetErrCode(`INSERT INTO test.od2(id, a) VALUES (1, 5) ON DUPLICATE KEY UPDATE a = DEFAULT(secret);`, errno.ErrColumnaccessDenied)
}

func TestUpdateColumnPrivilege(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost'`)
	tk.MustExec(`DROP TABLE IF EXISTS test.t1;`)
	tk.MustExec(`CREATE TABLE test.t1 (a int, b int);`)
	tk.MustExec(`INSERT INTO test.t1 VALUES (1, 2);`)

	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)

	userTk.MustGetErrCode(`UPDATE test.t1 SET a = 2`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT UPDATE(a) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`UPDATE test.t1 SET a = 2;`)
	tk.MustQuery(`SELECT * FROM test.t1`).Check(testkit.Rows(`2 2`))

	userTk.MustGetErrCode(`UPDATE test.t1 SET b = 3`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT UPDATE(b) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`UPDATE test.t1 SET b = 3`)

	userTk.MustGetErrCode(`UPDATE test.t1 SET b = 3 WHERE b = 1`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.t1 SET b = 3 ORDER BY b`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.t1 SET a = b + 1`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(b) ON test.t1 TO 'testuser'@'localhost';`)
	userTk.MustExec(`UPDATE test.t1 SET b = 3 WHERE b = 1`)
	userTk.MustExec(`UPDATE test.t1 SET b = 3 ORDER BY b`)
	userTk.MustExec(`UPDATE test.t1 SET a = b + 1`)

	tk.MustExec(`DROP TABLE IF EXISTS test.t2;`)
	tk.MustExec(`CREATE TABLE test.t2 (c int, d int);`)
	tk.MustExec(`INSERT INTO test.t2 VALUES (1, 2);`)

	userTk.MustGetErrCode(`UPDATE test.t1, test.t2 SET a = c WHERE b = d`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.t1, (SELECT c FROM test.t2 WHERE d = 2) AS tt SET a = tt.c	`, errno.ErrColumnaccessDenied)
	tk.MustExec(`GRANT SELECT(c,d) ON test.t2 TO 'testuser'@'localhost';`)
	userTk.MustExec(`UPDATE test.t1, test.t2 SET a = c WHERE b = d`)
	userTk.MustExec(`UPDATE test.t1, (SELECT c FROM test.t2 WHERE d = 2) AS tt SET a = tt.c	`)

	// Tables that are joined or read in a subquery but not updated require
	// SELECT even when none of their columns is referenced, also for
	// single-row updates by primary key.
	tk.MustExec(`CREATE TABLE test.dst (id int PRIMARY KEY, a int)`)
	tk.MustExec(`CREATE TABLE test.private (x int)`)
	tk.MustExec(`INSERT INTO test.dst VALUES (1, 0)`)
	tk.MustExec(`INSERT INTO test.private VALUES (7)`)
	tk.MustExec(`GRANT UPDATE(a), SELECT(id) ON test.dst TO 'testuser'@'localhost'`)
	userTk.MustGetErrCode(`UPDATE test.dst JOIN test.private ON TRUE SET test.dst.a = 1`, errno.ErrTableaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.dst SET a = (SELECT 1 FROM test.private LIMIT 1) WHERE id = 1`, errno.ErrTableaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.dst SET a = (SELECT 1 FROM test.private LIMIT 1)`, errno.ErrTableaccessDenied)
	tk.MustQuery(`SELECT a FROM test.dst`).Check(testkit.Rows("0"))
	tk.MustExec(`GRANT SELECT(x) ON test.private TO 'testuser'@'localhost'`)
	userTk.MustExec(`UPDATE test.dst JOIN test.private ON TRUE SET test.dst.a = 1`)
	userTk.MustExec(`UPDATE test.dst SET a = (SELECT 2 FROM test.private LIMIT 1) WHERE id = 1`)
	tk.MustQuery(`SELECT a FROM test.dst`).Check(testkit.Rows("2"))

	// Computing generated columns does not require SELECT on their inputs.
	tk.MustExec(`CREATE TABLE test.g (a int, b int AS (a + 1), c int AS (a * 2) STORED)`)
	tk.MustExec(`INSERT INTO test.g(a) VALUES (1)`)
	tk.MustExec(`GRANT UPDATE(a) ON test.g TO 'testuser'@'localhost'`)
	userTk.MustExec(`UPDATE test.g SET a = 2`)
	tk.MustQuery(`SELECT a, b, c FROM test.g`).Check(testkit.Rows("2 3 4"))
	userTk.MustGetErrCode(`UPDATE test.g SET a = 3 WHERE b = 3`, errno.ErrColumnaccessDenied)

	// Neither do virtual generated columns and expression indexes of a table
	// read in a subquery.
	tk.MustExec(`CREATE TABLE test.gs (a int, secret int, v int AS (secret + 1), KEY ((secret * 2)))`)
	tk.MustExec(`INSERT INTO test.gs(a, secret) VALUES (1, 42)`)
	tk.MustExec(`GRANT SELECT(a) ON test.gs TO 'testuser'@'localhost'`)
	userTk.MustQuery(`SELECT a FROM test.gs`).Check(testkit.Rows("1"))
	userTk.MustQuery(`SELECT a FROM test.gs WHERE a IN (SELECT a FROM test.gs)`).Check(testkit.Rows("1"))
	userTk.MustQuery(`SELECT (SELECT a FROM test.gs)`).Check(testkit.Rows("1"))
	userTk.MustGetErrCode(`SELECT (SELECT v FROM test.gs)`, errno.ErrColumnaccessDenied)

	// DEFAULT(col) reads the definition of col.
	tk.MustExec(`GRANT UPDATE(a) ON test.gs TO 'testuser'@'localhost'`)
	userTk.MustGetErrCode(`UPDATE test.gs SET a = DEFAULT(secret)`, errno.ErrColumnaccessDenied)
	userTk.MustExec(`UPDATE test.gs SET a = DEFAULT(a)`)
	// A bare DEFAULT writes the default of the assigned column and reads
	// nothing, so UPDATE on the column is enough.
	tk.MustExec(`CREATE TABLE test.ud (id int PRIMARY KEY, a int DEFAULT 7, secret int)`)
	tk.MustExec(`INSERT INTO test.ud VALUES (1, 0, 42)`)
	tk.MustExec(`GRANT UPDATE(a) ON test.ud TO 'testuser'@'localhost'`)
	userTk.MustExec(`UPDATE test.ud SET a = DEFAULT`)
	tk.MustQuery(`SELECT a FROM test.ud`).Check(testkit.Rows("7"))
	userTk.MustGetErrCode(`UPDATE test.ud SET a = DEFAULT(secret)`, errno.ErrColumnaccessDenied)
	// The same holds when a prepared statement is built again.
	userTk.MustExec(`SET @@tidb_enable_prepared_plan_cache = 0`)
	userTk.MustExec(`PREPARE ud_stmt FROM 'UPDATE test.ud SET a = DEFAULT'`)
	userTk.MustExec(`EXECUTE ud_stmt`)
	userTk.MustExec(`EXECUTE ud_stmt`)
	tk.MustExec(`ALTER TABLE test.ud ADD COLUMN extra int`)
	userTk.MustExec(`EXECUTE ud_stmt`)
	tk.MustExec(`GRANT SELECT(id) ON test.ud TO 'testuser'@'localhost'`)
	userTk.MustExec(`PREPARE ud_point_stmt FROM 'UPDATE test.ud SET a = DEFAULT WHERE id = 1'`)
	userTk.MustExec(`EXECUTE ud_point_stmt`)
	userTk.MustExec(`EXECUTE ud_point_stmt`)
	tk.MustExec(`REVOKE SELECT(id) ON test.ud FROM 'testuser'@'localhost'`)
	tk.MustExec(`GRANT SELECT(id) ON test.ud TO 'testuser'@'localhost'`)
	tk.MustExec(`UPDATE test.ud SET a = 0`)
	userTk.MustExec(`UPDATE test.ud SET a = DEFAULT WHERE id = 1`)
	tk.MustQuery(`SELECT a FROM test.ud`).Check(testkit.Rows("7"))

	// A point UPDATE or DELETE whose key cannot match any row still requires
	// the privileges of the statement.
	tk.MustExec(`CREATE TABLE test.pk (id tinyint PRIMARY KEY, a int)`)
	userTk.MustGetErrCode(`UPDATE test.pk SET a = 1 WHERE id = 1`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`UPDATE test.pk SET a = 1 WHERE id = 1000`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`DELETE FROM test.pk WHERE id = 1`, errno.ErrTableaccessDenied)
	userTk.MustGetErrCode(`DELETE FROM test.pk WHERE id = 1000`, errno.ErrTableaccessDenied)
	tk.MustExec(`GRANT DELETE ON test.pk TO 'testuser'@'localhost'`)
	userTk.MustGetErrCode(`DELETE FROM test.pk WHERE id = 1`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`DELETE FROM test.pk WHERE id = 1000`, errno.ErrColumnaccessDenied)
}

func TestColumnPrivilege4NonPreparePlanCache(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost';`)
	tk.MustExec(`CREATE TABLE test.t (a INT, b INT, KEY(b));`)
	tk.MustExec(`CREATE TABLE test.t1 (a INT, b INT, PRIMARY KEY(a));`)
	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)
	tk.MustExec("GRANT SELECT(a,b) ON test.t1 TO 'testuser'@'localhost';")

	for _, planCacheON := range []string{"0", "1"} {
		userTk.MustExec(fmt.Sprintf("SET tidb_enable_non_prepared_plan_cache = %s", planCacheON))
		tk.MustExec("GRANT SELECT(a,b) ON test.t TO 'testuser'@'localhost';")

		userTk.MustQuery(`SELECT * FROM test.t WHERE b < 5 AND a = 2;`)
		userTk.MustQuery(`SELECT * FROM test.t WHERE b < 5 AND a = 2;`)
		userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows(planCacheON))

		tk.MustExec("REVOKE SELECT(a) ON test.t FROM 'testuser'@'localhost';")
		userTk.MustGetErrCode(`SELECT * FROM test.t WHERE b < 5 AND a = 2;`, mysql.ErrColumnaccessDenied)

		tk.MustExec("GRANT SELECT(a) ON test.t TO 'testuser'@'localhost';")
		userTk.MustQuery(`SELECT * FROM test.t WHERE b < 5 AND a = 2;`)
		userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows(planCacheON))
	}

	// In this branch, the non-prepared plan cache can cache the point get plan,
	// so the column privilege must also be checked when the cached point get plan is reused.
	userTk.MustExec("SET tidb_enable_non_prepared_plan_cache = 1")
	userTk.MustQuery(`EXPLAIN SELECT * FROM test.t1 WHERE a = 1;`).CheckContain("Point_Get")
	userTk.MustQuery(`SELECT * FROM test.t1 WHERE a = 1;`)
	userTk.MustQuery(`SELECT * FROM test.t1 WHERE a = 1;`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))
	tk.MustExec("REVOKE SELECT(b) ON test.t1 FROM 'testuser'@'localhost';")
	userTk.MustGetErrCode(`SELECT * FROM test.t1 WHERE a = 1;`, mysql.ErrTableaccessDenied)
	userTk.MustGetErrCode(`SELECT b FROM test.t1 WHERE a = 1;`, mysql.ErrColumnaccessDenied)
	userTk.MustQuery(`SELECT a FROM test.t1 WHERE a = 1;`)
	tk.MustExec("GRANT SELECT(b) ON test.t1 TO 'testuser'@'localhost';")
	userTk.MustQuery(`SELECT * FROM test.t1 WHERE a = 1;`)
}

func TestColumnPrivilege4PreparePlanCache(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost';`)
	tk.MustExec(`CREATE TABLE test.t (a INT, b INT, KEY(b));`)
	tk.MustExec(`CREATE TABLE test.t1 (a INT, b INT, PRIMARY KEY(a));`)
	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)

	tk.MustExec("GRANT SELECT(a,b) ON test.t TO 'testuser'@'localhost';")
	tk.MustExec("GRANT SELECT(a,b) ON test.t1 TO 'testuser'@'localhost';")
	tk.MustQuery("EXPLAIN SELECT * FROM test.t WHERE a > 0").CheckNotContain("Point_Get")
	tk.MustQuery("EXPLAIN SELECT * FROM test.t1 WHERE a = 0").CheckContain("Point_Get")

	// For non point get
	userTk.MustExec("PREPARE stmt FROM 'SELECT * FROM test.t WHERE a > 0'")
	userTk.MustQuery(`EXECUTE stmt`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("0"))
	userTk.MustQuery(`EXECUTE stmt`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))
	tk.MustExec("REVOKE SELECT(a) ON test.t FROM 'testuser'@'localhost';")
	userTk.MustGetErrCode(`EXECUTE stmt`, mysql.ErrColumnaccessDenied)
	tk.MustExec("GRANT SELECT(a) ON test.t TO 'testuser'@'localhost';")
	userTk.MustQuery(`EXECUTE stmt`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))

	// For point get
	userTk.MustExec("PREPARE stmt1 FROM 'SELECT * FROM test.t1 WHERE a = 0'")
	userTk.MustQuery(`EXECUTE stmt1`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("0"))
	userTk.MustQuery(`EXECUTE stmt1`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))
	tk.MustExec("REVOKE SELECT(a) ON test.t1 FROM 'testuser'@'localhost';")
	userTk.MustGetErrCode(`EXECUTE stmt1`, mysql.ErrColumnaccessDenied)
	tk.MustExec("GRANT SELECT(a) ON test.t1 TO 'testuser'@'localhost';")
	userTk.MustQuery(`EXECUTE stmt1`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))

	// The privileges required by a cached plan follow schema changes made
	// after PREPARE: `*` now also reads the new column c.
	userTk.MustExec("PREPARE stmt2 FROM 'SELECT * FROM test.t WHERE a > 0'")
	userTk.MustQuery(`EXECUTE stmt2`)
	tk.MustExec("ALTER TABLE test.t ADD COLUMN c INT")
	tk.MustExec("GRANT SELECT(c) ON test.t TO 'testuser'@'localhost';")
	userTk.MustQuery(`EXECUTE stmt2`)
	userTk.MustQuery(`EXECUTE stmt2`)
	userTk.MustQuery(`SELECT @@last_plan_from_cache;`).Check(testkit.Rows("1"))
	tk.MustExec("REVOKE SELECT(c) ON test.t FROM 'testuser'@'localhost';")
	userTk.MustGetErrCode(`EXECUTE stmt2`, mysql.ErrTableaccessDenied)

	// Collecting the privileges again after a schema change does not execute
	// the statement's subqueries: each EXECUTE advances the sequence once.
	tk.MustExec("CREATE SEQUENCE test.seq")
	tk.MustExec("CREATE TABLE test.sq (a INT)")
	tk.MustExec("GRANT SELECT ON test.sq TO 'testuser'@'localhost'")
	tk.MustExec("GRANT SELECT, INSERT ON test.seq TO 'testuser'@'localhost'")
	userTk.MustExec("SET @@tidb_enable_prepared_plan_cache = 0")
	userTk.MustExec("PREPARE stmt3 FROM 'SELECT a FROM test.sq WHERE a < (SELECT NEXTVAL(test.seq))'")
	userTk.MustQuery("EXECUTE stmt3")
	before := userTk.MustQuery("SELECT LASTVAL(test.seq)").Rows()[0][0].(string)
	userTk.MustQuery("EXECUTE stmt3")
	afterOne := userTk.MustQuery("SELECT LASTVAL(test.seq)").Rows()[0][0].(string)
	tk.MustExec("ALTER TABLE test.sq ADD COLUMN b INT")
	userTk.MustQuery("EXECUTE stmt3")
	afterDDL := userTk.MustQuery("SELECT LASTVAL(test.seq)").Rows()[0][0].(string)
	step, err := strconv.Atoi(afterOne)
	require.NoError(t, err)
	base, err := strconv.Atoi(before)
	require.NoError(t, err)
	last, err := strconv.Atoi(afterDDL)
	require.NoError(t, err)
	require.Equal(t, step-base, last-step, "an EXECUTE after a schema change must advance the sequence as much as any other EXECUTE")

	// Collecting the privileges again does not reject scalar subqueries in
	// VALUES, which are not evaluated in that case.
	tk.MustExec("CREATE TABLE test.ins (a INT)")
	tk.MustExec("GRANT INSERT ON test.ins TO 'testuser'@'localhost'")
	userTk.MustExec("PREPARE stmt4 FROM 'INSERT INTO test.ins(a) VALUES ((SELECT a FROM test.sq LIMIT 1))'")
	userTk.MustExec("EXECUTE stmt4")
	tk.MustExec("ALTER TABLE test.ins ADD COLUMN b INT")
	userTk.MustExec("EXECUTE stmt4")
	tk.MustExec("REVOKE SELECT ON test.sq FROM 'testuser'@'localhost'")
	tk.MustExec("ALTER TABLE test.ins ADD COLUMN c INT")
	userTk.MustGetErrCode("EXECUTE stmt4", mysql.ErrColumnaccessDenied)

	// Issue #73300: derived tables must still collect newly added columns.
	tk.MustExec("CREATE TABLE test.derived (a INT)")
	tk.MustExec("INSERT INTO test.derived VALUES (1)")
	tk.MustExec("GRANT SELECT(a) ON test.derived TO 'testuser'@'localhost'")
	userTk.MustExec("SET @@tidb_enable_prepared_plan_cache = 1")
	userTk.MustExec("PREPARE derived FROM 'SELECT * FROM (SELECT * FROM test.derived) dt'")
	userTk.MustQuery("EXECUTE derived").Check(testkit.Rows("1"))
	tk.MustExec("ALTER TABLE test.derived ADD COLUMN b INT DEFAULT 2")
	userTk.MustGetErrCode("EXECUTE derived", mysql.ErrTableaccessDenied)
	tk.MustExec("GRANT SELECT(b) ON test.derived TO 'testuser'@'localhost'")
	userTk.MustQuery("EXECUTE derived").Check(testkit.Rows("1 2"))
	userTk.MustQuery("EXECUTE derived").Check(testkit.Rows("1 2"))
	tk.MustExec("REVOKE SELECT(b) ON test.derived FROM 'testuser'@'localhost'")
	userTk.MustGetErrCode("EXECUTE derived", mysql.ErrTableaccessDenied)
}

func TestColumnPrivilege4Views(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost';`)
	tk.MustExec(`CREATE TABLE test.t (a INT);`)
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.v1 AS SELECT * FROM test.t`)
	tk.MustExec(`CREATE SQL SECURITY INVOKER VIEW test.v2 AS SELECT * FROM test.t`)
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.v3 AS SELECT * FROM test.v1`)
	tk.MustExec(`CREATE SQL SECURITY INVOKER VIEW test.v4 AS SELECT * FROM test.v1`)
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.v5 AS SELECT * FROM test.v2`)
	tk.MustExec(`CREATE SQL SECURITY INVOKER VIEW test.v6 AS SELECT * FROM test.v2`)

	// ┌─────┐     ┌─────┐     ┌─────┐     ┌─────┐
	// │ v3  │     │ v4  │     │ v5  │     │ v6  │
	// └─────┘     └─────┘     └─────┘     └─────┘
	//     \          │           │          /
	//       \        │           │        /
	//         \   ┌─────┐     ┌─────┐   /
	//           \ │ v1  │     │  v2 │/
	//             └─────┘     └─────┘
	//                 \          /
	//                  \        /
	//                   \─────┐/
	//                   │  t  │
	//                   └─────┘

	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)

	// 1. testuser has only SELECT privilege of test.t
	tk.MustExec(`GRANT SELECT(a) ON test.t to 'testuser'@'localhost';`)
	userTk.MustQuery(`SELECT * FROM test.t`)
	userTk.MustContainErrMsg("SELECT * FROM test.v1",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v1'")
	userTk.MustContainErrMsg("SELECT * FROM test.v2",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v2'")
	userTk.MustContainErrMsg("SELECT * FROM test.v3",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v3'")
	userTk.MustContainErrMsg("SELECT * FROM test.v4",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v4'")
	userTk.MustContainErrMsg("SELECT * FROM test.v5",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v5'")
	userTk.MustContainErrMsg("SELECT * FROM test.v6",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v6'")

	// 2. testuser has SELECT privilege of test.v1 and test.v2
	tk.MustExec(`GRANT SELECT(a) ON test.v1 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v2 to 'testuser'@'localhost';`)
	userTk.MustQuery(`SELECT * FROM test.v1`)
	userTk.MustQuery(`SELECT * FROM test.v2`)
	userTk.MustContainErrMsg("SELECT * FROM test.v3",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v3'")
	userTk.MustContainErrMsg("SELECT * FROM test.v4",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v4'")
	userTk.MustContainErrMsg("SELECT * FROM test.v5",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v5'")
	userTk.MustContainErrMsg("SELECT * FROM test.v6",
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v6'")

	// 3. testuser has SELECT privilege of test.v3, test.v4, test.v5, test.v6
	tk.MustExec(`REVOKE SELECT(a) ON test.v1 from 'testuser'@'localhost';`)
	tk.MustExec(`REVOKE SELECT(a) ON test.v2 from 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v3 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v4 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v5 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v6 to 'testuser'@'localhost';`)
	userTk.MustContainErrMsg(`SELECT * FROM test.v1`,
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v1'")
	userTk.MustContainErrMsg(`SELECT * FROM test.v2`,
		"[planner:1142]SELECT command denied to user 'testuser'@'localhost' for table 'v2'")
	userTk.MustQuery(`SELECT * FROM test.v3`)
	userTk.MustContainErrMsg(`SELECT * FROM test.v4`,
		"[planner:1356]View 'test.v4' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them")
	userTk.MustQuery(`SELECT * FROM test.v5`)
	userTk.MustContainErrMsg(`SELECT * FROM test.v6`,
		"[planner:1356]View 'test.v6' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them")

	// 4. testuser has SELECT privilege of test.v1, test.v2, test.v3, test.v4, test.v5, test.v6
	tk.MustExec(`GRANT SELECT(a) ON test.v1 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v2 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v3 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v4 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v5 to 'testuser'@'localhost';`)
	tk.MustExec(`GRANT SELECT(a) ON test.v6 to 'testuser'@'localhost';`)
	userTk.MustQuery(`SELECT * FROM test.v1`)
	userTk.MustQuery(`SELECT * FROM test.v2`)
	userTk.MustQuery(`SELECT * FROM test.v3`)
	userTk.MustQuery(`SELECT * FROM test.v4`)
	userTk.MustQuery(`SELECT * FROM test.v5`)
	userTk.MustQuery(`SELECT * FROM test.v6`)

	// 5. The column privilege check follows the table or view a column is read
	// from, not its alias, and is not skipped by an unrelated CTE name.
	tk.MustExec(`CREATE TABLE test.s (a INT, secret INT)`)
	tk.MustExec(`INSERT INTO test.s VALUES (1, 42)`)
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.vs AS SELECT a, secret FROM test.s`)
	tk.MustExec(`GRANT SELECT(a) ON test.s TO 'testuser'@'localhost'`)
	tk.MustExec(`GRANT SELECT ON test.vs TO 'testuser'@'localhost'`)
	userTk.MustQuery(`SELECT x.secret FROM test.vs AS x`).Check(testkit.Rows("42"))
	userTk.MustQuery(`SELECT x.a FROM test.vs AS x ORDER BY x.secret`).Check(testkit.Rows("1"))
	userTk.MustQuery(`SELECT COUNT(*) FROM test.vs AS x`).Check(testkit.Rows("1"))
	userTk.MustQuery(`SELECT x.a FROM test.vs AS x JOIN test.vs AS y USING (secret)`).Check(testkit.Rows("1"))
	userTk.MustQuery(`WITH c AS (SELECT secret FROM test.vs) SELECT c.secret FROM c`).Check(testkit.Rows("42"))
	userTk.MustGetErrCode(`SELECT vs.secret FROM test.s AS vs`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`SELECT vs.a FROM test.s AS vs NATURAL JOIN test.vs AS y`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`WITH s AS (SELECT 1 AS x) SELECT secret FROM test.s`, errno.ErrColumnaccessDenied)
	userTk.MustGetErrCode(`WITH s AS (SELECT 1 AS x) SELECT test.s.secret FROM s, test.s`, errno.ErrColumnaccessDenied)

	// 6. Reading a view without referencing its columns still requires SELECT
	// on the view.
	tk.MustExec(`CREATE USER 'nopriv'@'localhost'`)
	noPrivTk := testkit.NewTestKit(t, store)
	require.NoError(t, noPrivTk.Session().Auth(&auth.UserIdentity{Username: "nopriv", Hostname: "localhost"}, nil, nil, nil))
	noPrivTk.MustGetErrCode(`SELECT 1 FROM test.vs`, errno.ErrTableaccessDenied)
	noPrivTk.MustGetErrCode(`SELECT SUM(1) FROM test.vs`, errno.ErrTableaccessDenied)
	noPrivTk.MustGetErrCode(`SELECT EXISTS (SELECT 1 FROM test.vs)`, errno.ErrTableaccessDenied)
	tk.MustExec(`GRANT SELECT(a) ON test.vs TO 'nopriv'@'localhost'`)
	noPrivTk.MustQuery(`SELECT 1 FROM test.vs`).Check(testkit.Rows("1"))
	noPrivTk.MustQuery(`SELECT EXISTS (SELECT 1 FROM test.vs)`).Check(testkit.Rows("1"))

	// 7. A view column is identified by its own name, even when the view
	// renames the columns of its SELECT.
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.vswap(a, secret) AS SELECT secret, a FROM test.s`)
	tk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.vcalc(x) AS SELECT secret + 1 FROM test.s`)
	tk.MustExec(`GRANT SELECT(a) ON test.vswap TO 'nopriv'@'localhost'`)
	tk.MustExec(`GRANT SELECT(x) ON test.vcalc TO 'nopriv'@'localhost'`)
	noPrivTk.MustQuery(`SELECT a FROM test.vswap`).Check(testkit.Rows("42"))
	noPrivTk.MustQuery(`SELECT y.a FROM test.vswap AS y ORDER BY y.a`).Check(testkit.Rows("42"))
	noPrivTk.MustGetErrCode(`SELECT secret FROM test.vswap`, errno.ErrColumnaccessDenied)
	noPrivTk.MustQuery(`SELECT x FROM test.vcalc`).Check(testkit.Rows("43"))

	// 8. The definer of a view created through an anonymous account is that
	// account (''@'%'), not the connection host.
	tk.MustExec(`CREATE USER ''@'%'`)
	tk.MustExec(`GRANT CREATE VIEW ON test.* TO ''@'%'`)
	tk.MustExec(`GRANT SELECT(a) ON test.s TO ''@'%'`)
	anonTk := testkit.NewTestKit(t, store)
	require.NoError(t, anonTk.Session().Auth(&auth.UserIdentity{Username: "", Hostname: "10.0.0.1"}, nil, nil, nil))
	anonTk.MustExec(`CREATE SQL SECURITY DEFINER VIEW test.vanon AS SELECT a FROM test.s`)
	tk.MustExec(`GRANT SELECT ON test.vanon TO 'nopriv'@'localhost'`)
	noPrivTk.MustQuery(`SELECT a FROM test.vanon`).Check(testkit.Rows("1"))
}

func TestColumnPrivilege4TraceAndExplain(t *testing.T) {
	store := createStoreAndPrepareDB(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`CREATE USER 'testuser'@'localhost';`)
	tk.MustExec(`CREATE TABLE test.t (a INT, b INT, c INT);`)
	userTk := testkit.NewTestKit(t, store)
	err := userTk.Session().Auth(&auth.UserIdentity{Username: "testuser", Hostname: "localhost"}, nil, nil, nil)
	require.NoError(t, err)

	traceSQL := "TRACE SELECT * FROM test.t"
	explainSQL := "EXPLAIN SELECT a,b,c FROM test.t"
	grantSQL := "GRANT SELECT(%s) ON test.t TO 'testuser'@'localhost';"

	for _, colName := range []string{"a", "b", "c"} {
		userTk.MustQuery(traceSQL).CheckContain("session.RollbackTxn")
		userTk.MustGetErrCode(explainSQL, mysql.ErrColumnaccessDenied)
		tk.MustExec(fmt.Sprintf(grantSQL, colName))
	}

	userTk.MustQuery(traceSQL).CheckNotContain("session.RollbackTxn")
	userTk.MustQuery(explainSQL)
}
