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

package privilege

import (
	"context"
	"fmt"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege/conn"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
)

// AnyColumn is passed as the column to check SELECT on the table or on any
// of its columns, e.g. for `SELECT COUNT(*) FROM t`. It must be longer than
// mysql.MaxColumnNameLength (64), so it never collides with the name of a
// real column, such as a column named `*`. This is enforced by tests.
const AnyColumn = "<any column: this marker is longer than the 64-character limit of column names>"

type keyType int

func (k keyType) String() string {
	return "privilege-key"
}

// VerificationInfo records some information returned by Manager.ConnectionVerification
type VerificationInfo struct {
	// InSandBoxMode indicates that the session will enter sandbox mode, and only execute statement for resetting password.
	InSandBoxMode bool
	// FailedDueToWrongPassword indicates that the verification failed due to wrong password.
	FailedDueToWrongPassword bool
	// ResourceGroupName records the resource group name for the user.
	ResourceGroupName string
}

// Manager is the interface for providing privilege related operations.
type Manager interface {
	// ShowGrants shows granted privileges for user.
	ShowGrants(ctx context.Context, sctx sessionctx.Context, user *auth.UserIdentity, roles []*auth.RoleIdentity) ([]string, error)

	// FetchColumnPrivileges gets column privilege for user
	FetchColumnPrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error)

	// FetchTablePrivileges gets table privilege for user
	FetchTablePrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error)

	// FetchSchemaPrivileges gets schema privilege for user
	FetchSchemaPrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error)

	// RequestVerification verifies user privilege for the request.
	// If table is "", only check global/db scope privileges.
	// If table is not "", check global/db/table scope privileges.
	// priv should be a defined constant like CreatePriv, if pass AllPrivMask to priv,
	// this means any privilege would be OK.
	RequestVerification(activeRole []*auth.RoleIdentity, db, table, column string, priv mysql.PrivilegeType) bool

	// RequestVerificationWithUser verifies specific user privilege for the request.
	RequestVerificationWithUser(ctx context.Context, db, table, column string, priv mysql.PrivilegeType, user *auth.UserIdentity) bool

	// HasExplicitlyGrantedDynamicPrivilege verifies is a user has a dynamic privilege granted
	// without using the SUPER privilege as a fallback.
	HasExplicitlyGrantedDynamicPrivilege(activeRoles []*auth.RoleIdentity, privName string, grantable bool) bool

	// RequestDynamicVerification verifies user privilege for a DYNAMIC privilege.
	// Dynamic privileges are only assignable globally, and have their own grantable attribute.
	RequestDynamicVerification(activeRoles []*auth.RoleIdentity, privName string, grantable bool) bool

	// RequestDynamicVerificationWithUser verifies a DYNAMIC privilege for a specific user.
	RequestDynamicVerificationWithUser(ctx context.Context, privName string, grantable bool, user *auth.UserIdentity) bool

	// VerifyAccountAutoLockInMemory checks the cached lock. A (true, nil) result
	// means the lock has expired and login must recheck it in storage before unlocking.
	VerifyAccountAutoLockInMemory(user string, host string) (bool, error)

	// IsAccountAutoLockEnabled verifies whether the account has enabled Failed-Login Tracking and Temporary Account Locking.
	IsAccountAutoLockEnabled(user string, host string) bool

	// ConnectionVerification verifies user privilege for connection.
	// Requires exact match on user name and host name.
	ConnectionVerification(user *auth.UserIdentity, authUser, authHost string, auth, salt []byte, sessionVars *variable.SessionVars, authConn conn.AuthConn) (VerificationInfo, error)

	// AuthSuccess records auth success state
	AuthSuccess(authUser, authHost string)

	// GetAuthWithoutVerification uses to get auth name without verification.
	// Requires exact match on user name and host name.
	GetAuthWithoutVerification(user, host string) bool

	// VerifyResetConnectionAccount checks locks and password expiration for the
	// exact account authenticated at login. COM_RESET_CONNECTION supplies no password.
	VerifyResetConnectionAccount(ctx context.Context, sctx sessionctx.Context, user *auth.UserIdentity) (VerificationInfo, error)

	// MatchIdentity matches an identity
	MatchIdentity(ctx context.Context, user, host string, skipNameResolve bool) (string, string, bool)

	// MatchUserResourceGroupName matches a user with specified resource group name
	MatchUserResourceGroupName(exec sqlexec.RestrictedSQLExecutor, resourceGroupName string) (string, bool)

	// GetUserResourceGroup returns the resource group bound to the account, or "" if it has none.
	// Requires exact match on user name and host name.
	GetUserResourceGroup(user, host string) string

	// DBIsVisible returns true is the database is visible to current user.
	DBIsVisible(activeRole []*auth.RoleIdentity, db string) bool

	// UserPrivilegesTable provide data for INFORMATION_SCHEMA.USER_PRIVILEGES table.
	UserPrivilegesTable(activeRoles []*auth.RoleIdentity, user, host string) [][]types.Datum

	// ActiveRoles active roles for current session.
	// The first illegal role will be returned.
	ActiveRoles(ctx context.Context, sctx sessionctx.Context, roleList []*auth.RoleIdentity) (bool, string)

	// FindEdge find if there is an edge between role and user.
	FindEdge(ctx context.Context, role *auth.RoleIdentity, user *auth.UserIdentity) bool

	// GetDefaultRoles returns all default roles for certain user.
	GetDefaultRoles(ctx context.Context, user, host string) []*auth.RoleIdentity

	// GetAllRoles return all roles of user.
	GetAllRoles(user, host string) []*auth.RoleIdentity

	// IsDynamicPrivilege returns if a privilege is in the list of privileges.
	IsDynamicPrivilege(privNameInUpper string) bool

	// GetAuthPluginForConnection gets the authentication plugin used in connection establishment.
	GetAuthPluginForConnection(ctx context.Context, user, host string) (string, error)

	//GetUserResources gets the max user connections for the account identified by the user and host
	GetUserResources(user, host string) (int64, error)
}

// ReplicaWriterAdminPriv is the dynamic privilege name that allows a session
// to write to databases that are in read-only mode (e.g. replication threads).
const ReplicaWriterAdminPriv = "RESTRICTED_REPLICA_WRITER_ADMIN"

type schemaReadOnlyBypassKey struct{}

func (schemaReadOnlyBypassKey) String() string { return "schema-read-only-bypass" }

// WithInternalSchemaReadOnlyBypass authorizes a trusted internal operation for
// the specified databases. The caller must authorize the parent operation and
// restore the previous value before returning a pooled session.
func WithInternalSchemaReadOnlyBypass(ctx sessionctx.Context, databases ...string) func() {
	key := schemaReadOnlyBypassKey{}
	previous := ctx.Value(key)
	ctx.SetValue(key, databases)
	return func() { ctx.SetValue(key, previous) }
}

// CanWriteReadOnlySchema accepts an explicit user grant or a database-scoped
// authorization inherited by trusted internal work; internal SQL alone is insufficient.
// Trusted BR restore is an explicit exception after the restore entrypoint's
// authorization. Incremental DDL covers its recorded write dependencies; other
// restore operations cover their current target database, including restoring
// the source ReadOnly flag. SUPER alone still does not authorize ordinary writes.
func CanWriteReadOnlySchema(ctx interface {
	Value(fmt.Stringer) any
	GetSessionVars() *variable.SessionVars
}, database string) bool {
	if HasExplicitReplicaWriterAdmin(ctx) {
		return true
	}
	databases, _ := ctx.Value(schemaReadOnlyBypassKey{}).([]string)
	for _, target := range databases {
		if target == database {
			return true
		}
	}
	return false
}

// HasExplicitReplicaWriterAdmin reports whether an authenticated session may
// bypass database read-only checks. SUPER and internal sessions do not imply it.
func HasExplicitReplicaWriterAdmin(ctx interface {
	Value(fmt.Stringer) any
	GetSessionVars() *variable.SessionVars
}) bool {
	vars := ctx.GetSessionVars()
	if vars.User == nil {
		return false
	}
	manager := GetPrivilegeManager(ctx)
	return manager != nil && manager.HasExplicitlyGrantedDynamicPrivilege(vars.ActiveRoles, ReplicaWriterAdminPriv, false)
}

const key keyType = 0

// BindPrivilegeManager binds Manager to context.
func BindPrivilegeManager(ctx sessionctx.Context, pc Manager) {
	ctx.SetValue(key, pc)
}

type privilegeManagerKeyProvider interface {
	// Value returns the value associated with this context for key.
	Value(key fmt.Stringer) any
}

// GetPrivilegeManager gets Checker from context.
func GetPrivilegeManager(ctx privilegeManagerKeyProvider) Manager {
	if v, ok := ctx.Value(key).(Manager); ok {
		return v
	}
	return nil
}
