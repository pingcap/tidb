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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package session

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/extension/enterprise/audit"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege/privileges"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/pkdb_smcrypto/keytest"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// enableDutySeparation turns the config on and leaves the process-wide flag as
// a starting node has it: unset until the sysvar table has been read.
func enableDutySeparation(t *testing.T) {
	original := *config.GetGlobalConfig()
	flag := variable.EnableDutySeparationMode.Load()
	t.Cleanup(func() {
		config.StoreGlobalConfig(&original)
		variable.EnableDutySeparationMode.Store(flag)
	})
	config.UpdateGlobal(func(c *config.Config) { c.Security.TidbEnableDutySeparationMode = true })
	variable.EnableDutySeparationMode.Store(variable.DefTiDBEnableDutySeparationMode)
}

// requireDutyRolesComplete checks that the four admin roles exist with their
// grants, which is 29 signed privilege records, and that the sysvar says so.
func requireDutyRolesComplete(t *testing.T, dom *domain.Domain, se *session) {
	restricted := se.GetRestrictedSQLExecutor()
	require.Equal(t, []string{"audit_admin", "database_admin", "root", "security_admin", "system_admin"},
		queryStringsExec(t, restricted, "SELECT User FROM mysql.user ORDER BY User"))
	require.Equal(t, []string{"ON"}, queryStringsExec(t, restricted,
		"SELECT VARIABLE_VALUE FROM mysql.global_variables WHERE VARIABLE_NAME='tidb_enable_duty_separation_mode'"))
	require.Equal(t, 29, countSignatures(t, restricted))
	unsigned, total, err := privileges.CountUnsignedPrivilegeRecords(context.Background(), restricted)
	require.NoError(t, err)
	require.Equal(t, 29, total)
	require.Equal(t, 0, unsigned)
	verify := dom.PrivilegeHandle().Get()
	for _, tc := range []struct {
		role string
		priv mysql.PrivilegeType
	}{
		{"system_admin", mysql.CreatePriv},
		{"security_admin", mysql.CreateUserPriv},
		{"database_admin", mysql.SelectPriv},
		{"audit_admin", mysql.ReloadPriv},
	} {
		require.True(t, verify.RequestVerification(nil, tc.role, "%", "", "", "", tc.priv), tc.role)
	}
}

// newestSignatureTime returns when the newest signature was written. Signing
// a row again replaces its signature, which gets a new time.
func newestSignatureTime(t *testing.T, executor sqlexec.RestrictedSQLExecutor) string {
	times := queryStringsExec(t, executor,
		"SELECT DATE_FORMAT(MAX(created_at), '%Y-%m-%d %H:%i:%s') FROM mysql.tidb_privilege_integrity")
	require.Len(t, times, 1)
	return times[0]
}

// What a node leaves behind when it exits before the admin roles are
// complete, here one role, is finished by its next start. That start is a
// Normal one, because bootstrap is committed before the roles are created.
func TestDutySeparationResumesAfterInterruptedStart(t *testing.T) {
	enableSMCryptoSoftware(t)
	audit.Register4Test()
	keyring := &keytest.Store{}
	store, dom, se := bootstrapCluster(t, keyring)
	MustExec(t, rootSession(t, store), "create role system_admin")
	dom.Close()

	enableDutySeparation(t)
	dom, se = bootstrapWithKeyring(t, store, keyring)
	t.Cleanup(dom.Close)
	require.True(t, variable.EnableDutySeparationMode.Load(), "the node serves with duty separation after resuming")
	requireDutyRolesComplete(t, dom, se)
}

// Once the roles are complete a restart leaves them alone, although the node
// has not loaded the process-wide flag yet.
func TestDutySeparationRestartDoesNotRepeatCompletedStart(t *testing.T) {
	enableSMCryptoSoftware(t)
	enableDutySeparation(t)
	audit.Register4Test()
	keyring := &keytest.Store{}
	store, dom, se := bootstrapCluster(t, keyring)
	requireDutyRolesComplete(t, dom, se)
	before := newestSignatureTime(t, se.GetRestrictedSQLExecutor())
	dom.Close()

	variable.EnableDutySeparationMode.Store(variable.DefTiDBEnableDutySeparationMode)
	// A signature written again would get a later time.
	time.Sleep(1100 * time.Millisecond)
	dom, se = bootstrapWithKeyring(t, store, keyring)
	t.Cleanup(dom.Close)
	requireDutyRolesComplete(t, dom, se)
	require.Equal(t, before, newestSignatureTime(t, se.GetRestrictedSQLExecutor()),
		"a restart must not run the statements again")
}

// Resuming does not repair an admin role whose row was changed and lost its
// signature: the grant refuses to touch the row, so a start never signs the
// change.
func TestDutySeparationResumeRefusesChangedRole(t *testing.T) {
	enableSMCryptoSoftware(t)
	store, dom, se := bootstrapCluster(t, &keytest.Store{})
	t.Cleanup(dom.Close)
	root := rootSession(t, store)
	MustExec(t, root, "create role system_admin")
	MustExec(t, root, "update mysql.user set Super_priv='Y' where User='system_admin'")
	restricted := se.GetRestrictedSQLExecutor()
	const systemAdminSignature = " WHERE record_type='user' AND record_key LIKE '%system_admin'"
	execInternal(t, restricted, "DELETE FROM mysql.tidb_privilege_integrity"+systemAdminSignature)
	require.Empty(t, queryStringsExec(t, restricted,
		"SELECT record_key FROM mysql.tidb_privilege_integrity"+systemAdminSignature))

	sess, err := CreateSession(store)
	require.NoError(t, err)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	statements := executor.DutyRoles["system_admin"]
	_, err = sess.ExecuteInternal(ctx, statements[0])
	require.NoError(t, err, "the existing role is left as it is")
	_, err = sess.ExecuteInternal(ctx, statements[1])
	require.ErrorContains(t, err, "privilege integrity baseline is missing")
	require.Empty(t, queryStringsExec(t, restricted,
		"SELECT record_key FROM mysql.tidb_privilege_integrity"+systemAdminSignature))
	require.Equal(t, []string{"Y"}, queryStringsExec(t, restricted,
		"SELECT CAST(Super_priv AS CHAR) FROM mysql.user WHERE User='system_admin'"), "the change is not undone either")
}
