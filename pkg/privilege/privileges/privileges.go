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

package privileges

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	jwtRepo "github.com/lestrrat-go/jwx/v2/jwt"
	"github.com/lestrrat-go/jwx/v2/jwt/openid"
	"github.com/pingcap/tidb/pkg/extension"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/privilege/conn"
	"github.com/pingcap/tidb/pkg/privilege/privileges/ldap"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/logutil"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	tlsutil "github.com/pingcap/tidb/pkg/util/tls"
	"go.uber.org/zap"
)

// SkipWithGrant causes the server to start without using the privilege system at all.
var SkipWithGrant = false

var _ privilege.Manager = (*UserPrivileges)(nil)
var dynamicPrivs = []string{
	"BACKUP_ADMIN",
	"RESTORE_ADMIN",
	"SYSTEM_USER",
	"SYSTEM_VARIABLES_ADMIN",
	"ROLE_ADMIN",
	"CONNECTION_ADMIN",
	"PLACEMENT_ADMIN",                 // Can Create/Drop/Alter PLACEMENT POLICY
	"CREATE MASKING POLICY",           // Can Create MASKING POLICY
	"ALTER MASKING POLICY",            // Can Alter MASKING POLICY
	"DROP MASKING POLICY",             // Can Drop MASKING POLICY
	"DASHBOARD_CLIENT",                // Can login to the TiDB-Dashboard.
	"RESTRICTED_TABLES_ADMIN",         // Can see system tables when SEM is enabled
	"RESTRICTED_STATUS_ADMIN",         // Can see all status vars when SEM is enabled.
	"RESTRICTED_VARIABLES_ADMIN",      // Can see all variables when SEM is enabled
	"RESTRICTED_USER_ADMIN",           // User can not have their access revoked by SUPER users.
	"RESTRICTED_CONNECTION_ADMIN",     // Can not be killed by PROCESS/CONNECTION_ADMIN privilege
	"RESTRICTED_REPLICA_WRITER_ADMIN", // Can write to the sever even when tidb_restriced_read_only is turned on.
	"RESTRICTED_PRIV_ADMIN",           // Can grant the restricted priv to others
	"RESTRICTED_SQL_ADMIN",            // Can execute restricted SQL statements
	"RESOURCE_GROUP_ADMIN",            // Create/Drop/Alter RESOURCE GROUP
	"AFFINITY_TABLE_GROUP_ADMIN",      // Create/Drop AFFINITY TABLE GROUP
	"RESOURCE_GROUP_USER",             // Can change the resource group of current session.
	"TRAFFIC_CAPTURE_ADMIN",           // Can capture traffic
	"TRAFFIC_REPLAY_ADMIN",            // Can replay traffic
	"APPLICATION_PASSWORD_ADMIN",      // Self-service RETAIN CURRENT PASSWORD / DISCARD OLD PASSWORD; cross-user retain/discard requires CREATE USER.
}
var dynamicPrivLock sync.Mutex
var defaultTokenLife = 15 * time.Minute

// dualPasswordFallbackLogger rate-limits the "authenticated using retained
// (secondary) password" info log so a partially-rotated high-churn service
// doesn't flood logs. One entry per minute per process is enough for an
// operator to confirm a rotation is in progress; auth events themselves are
// recorded separately.
var dualPasswordFallbackLogger = logutil.SampleLoggerFactory(
	time.Minute, 1, zap.String(logutil.LogFieldCategory, "auth"),
)

// UserPrivileges implements privilege.Manager interface.
// This is used to check privilege for the current user.
type UserPrivileges struct {
	user string
	host string
	*Handle
	extensionAccessCheckFuncs []extension.AccessCheckFunc
	authPlugins               map[string]*extension.AuthPlugin

	authPluginRequestVerification        func(user, host string, activeRoles []*auth.RoleIdentity, db, table, column string, priv mysql.PrivilegeType) bool
	authPluginRequestDynamicVerification func(activeRoles []*auth.RoleIdentity, user, host, privName string, grantable bool) bool
}

// NewUserPrivileges creates a new UserPrivileges
func NewUserPrivileges(handle *Handle, extension *extension.Extensions) *UserPrivileges {
	return &UserPrivileges{
		Handle:                    handle,
		extensionAccessCheckFuncs: extension.GetAccessCheckFuncs(),
		authPlugins:               extension.GetAuthPlugins(),
	}
}

// resolveUserForVerification resolves the account used by *WithUser checks.
//
// MySQL behavior and drawbacks:
//   - Authenticated UserIdentity values carry AuthUsername/AuthHostname (either
//     of which may be empty for `”@'host'` or `'user'@”`, so we check `!= "" || != ""`).
//   - Unauthenticated UserIdentity values may represent either an explicit SQL
//     account (DEFINER, ALTER/DROP USER, SEM DDL) or a client address (e.g. KILL
//     via ProcessInfo.Host). Falling back to host-pattern matching preserves
//     MySQL 8.x wildcard DEFINER fallback when no exact account exists and keeps
//     client-host callers working, but has the drawback that checks targeting a
//     non-existent exact account (e.g. DROP USER IF EXISTS 'u'@'127.0.0.1') can
//     still match a wildcard sibling ('u'@'%').
//
// Our choice:
//   - Conservatively use AuthUsername/AuthHostname when set; otherwise prefer an
//     exact account lookup (matchExactUser) so existing exact accounts never fall
//     through to wildcard siblings, and only fall back to matchUser when no exact
//     account exists.
//
// TODO: After propagating resolved AuthUsername/AuthHostname into client-host
// callers (such as ProcessInfo for KILL) and finalizing non-existent account
// and explicit DEFINER semantics, consider moving *WithUser verification to a
// stricter exact-account mode without wildcard fallback.
func (p *UserPrivileges) resolveUserForVerification(ctx context.Context, user *auth.UserIdentity) (*MySQLPrivilege, string, string, []*auth.RoleIdentity) {
	u, h := user.Username, user.Hostname
	hasAuth := user.AuthUsername != "" || user.AuthHostname != ""
	if hasAuth {
		u, h = user.AuthUsername, user.AuthHostname
	}
	terror.Log(p.Handle.ensureActiveUser(ctx, u))
	mysqlPriv := p.Handle.Get()
	if !hasAuth {
		if rec := mysqlPriv.matchExactUser(u, h); rec != nil {
			u, h = rec.User, rec.Host
		} else if rec := mysqlPriv.matchUser(u, h); rec != nil {
			u, h = rec.User, rec.Host
		}
	}
	return mysqlPriv, u, h, mysqlPriv.getDefaultRoles(u, h)
}

// RequestDynamicVerificationWithUser implements the Manager interface.
func (p *UserPrivileges) RequestDynamicVerificationWithUser(ctx context.Context, privName string, grantable bool, user *auth.UserIdentity) bool {
	if SkipWithGrant {
		return true
	}

	if user == nil {
		return false
	}

	mysqlPriv, u, h, roles := p.resolveUserForVerification(ctx, user)
	return mysqlPriv.RequestDynamicVerification(roles, u, h, privName, grantable)
}

// HasExplicitlyGrantedDynamicPrivilege checks if a user has a DYNAMIC privilege
// without accepting SUPER privilege as a fallback.
func (p *UserPrivileges) HasExplicitlyGrantedDynamicPrivilege(activeRoles []*auth.RoleIdentity, privName string, grantable bool) bool {
	if SkipWithGrant {
		return true
	}
	if p.user == "" && p.host == "" {
		return true
	}

	mysqlPriv := p.Handle.Get()
	return mysqlPriv.HasExplicitlyGrantedDynamicPrivilege(activeRoles, p.user, p.host, privName, grantable)
}

// RequestDynamicVerification implements the Manager interface.
func (p *UserPrivileges) RequestDynamicVerification(activeRoles []*auth.RoleIdentity, privName string, grantable bool) bool {
	if SkipWithGrant {
		return true
	}
	if p.user == "" && p.host == "" {
		return true
	}

	mysqlPriv := p.Handle.Get()
	if !mysqlPriv.RequestDynamicVerification(activeRoles, p.user, p.host, privName, grantable) {
		return false
	}
	return p.authPluginRequestDynamicVerification == nil || p.authPluginRequestDynamicVerification(activeRoles, p.user, p.host, privName, grantable)
}

// RequestVerification implements the Manager interface.
func (p *UserPrivileges) RequestVerification(activeRoles []*auth.RoleIdentity, db, table, column string, priv mysql.PrivilegeType) bool {
	if SkipWithGrant {
		return true
	}

	if p.user == "" && p.host == "" {
		return true
	}

	// Skip check for system databases.
	// See https://dev.mysql.com/doc/refman/5.7/en/information-schema.html
	dbLowerName := strings.ToLower(db)
	tblLowerName := strings.ToLower(table)

	// If SEM is enabled and the user does not have the RESTRICTED_TABLES_ADMIN privilege
	// There are some hard rules which overwrite system tables and schemas as read-only at most.
	semEnabled := sem.IsEnabled()
	if semEnabled && !p.RequestDynamicVerification(activeRoles, "RESTRICTED_TABLES_ADMIN", false) {
		if sem.IsInvisibleTable(dbLowerName, tblLowerName) {
			return false
		}
		if metadef.IsMemOrSysDB(dbLowerName) {
			switch priv {
			case mysql.CreatePriv, mysql.AlterPriv, mysql.DropPriv, mysql.IndexPriv, mysql.CreateViewPriv,
				mysql.InsertPriv, mysql.UpdatePriv, mysql.DeletePriv:
				return false
			}
		}
	}

	if metadef.IsMemDB(dbLowerName) {
		switch priv {
		case mysql.CreatePriv, mysql.AlterPriv, mysql.DropPriv, mysql.IndexPriv, mysql.CreateViewPriv,
			mysql.InsertPriv, mysql.UpdatePriv, mysql.DeletePriv, mysql.ReferencesPriv, mysql.ExecutePriv,
			mysql.ShowViewPriv, mysql.LockTablesPriv:
			return false
		}
		if dbLowerName == metadef.InformationSchemaName.L {
			return true
		} else if dbLowerName == metadef.MetricSchemaName.L {
			// PROCESS is the same with SELECT for metrics_schema.
			if priv == mysql.SelectPriv && infoschema.IsMetricTable(table) {
				priv |= mysql.ProcessPriv
			}
		}
	}

	for _, fn := range p.extensionAccessCheckFuncs {
		for _, dynPriv := range fn(db, table, column, priv, semEnabled) {
			if !p.RequestDynamicVerification(activeRoles, dynPriv, false) {
				return false
			}
		}
	}

	mysqlPriv := p.Handle.Get()
	if !mysqlPriv.requestVerification(activeRoles, p.user, p.host, db, table, column, priv) {
		return false
	}
	return p.authPluginRequestVerification == nil || p.authPluginRequestVerification(p.user, p.host, activeRoles, db, table, column, priv)
}

// RequestVerificationWithUser implements the Manager interface.
func (p *UserPrivileges) RequestVerificationWithUser(ctx context.Context, db, table, column string, priv mysql.PrivilegeType, user *auth.UserIdentity) bool {
	if SkipWithGrant {
		return true
	}
	if user == nil {
		return false
	}
	if user.Username == "" && user.Hostname == "" {
		return true
	}

	// Skip check for INFORMATION_SCHEMA database.
	// See https://dev.mysql.com/doc/refman/5.7/en/information-schema.html
	if strings.EqualFold(db, metadef.InformationSchemaName.O) {
		return true
	}

	mysqlPriv, u, h, roles := p.resolveUserForVerification(ctx, user)
	return mysqlPriv.requestVerification(roles, u, h, db, table, column, priv)
}

func (p *UserPrivileges) authenticateWithPlugin(user *auth.UserIdentity, authentication, salt []byte, sessionVars *variable.SessionVars, authConn conn.AuthConn, authPlugin *extension.AuthPlugin, pwd string) error {
	authRequest := extension.AuthenticateRequest{
		User:             user.Username,
		StoredAuthString: pwd,
		InputAuthString:  authentication,
		Salt:             salt,
		ConnState:        sessionVars.TLSConnectionState,
		AuthConn:         authConn,
	}
	if err := authPlugin.AuthenticateUser(authRequest); err != nil {
		logutil.BgLogger().Warn("verify through extension auth plugin failed",
			zap.String("plugin", authPlugin.Name), zap.String("username", user.Username), zap.Error(err))
		hasPassword := "YES"
		if len(authentication) == 0 {
			hasPassword = "NO"
		}
		return ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
	}

	// The callbacks survive COM_RESET_CONNECTION. Capture only the connection's
	// TLS state so they don't keep the original session variables alive.
	tlsState := sessionVars.TLSConnectionState
	if authPlugin.VerifyPrivilege != nil {
		p.authPluginRequestVerification = func(user, host string, activeRoles []*auth.RoleIdentity, db, table, column string, priv mysql.PrivilegeType) bool {
			return authPlugin.VerifyPrivilege(extension.VerifyStaticPrivRequest{
				User:        user,
				Host:        host,
				DB:          db,
				Table:       table,
				Column:      column,
				StaticPriv:  priv,
				ConnState:   tlsState,
				ActiveRoles: activeRoles,
			})
		}
	}
	if authPlugin.VerifyDynamicPrivilege != nil {
		p.authPluginRequestDynamicVerification = func(activeRoles []*auth.RoleIdentity, user, host, privName string, grantable bool) bool {
			return authPlugin.VerifyDynamicPrivilege(extension.VerifyDynamicPrivRequest{
				User:        user,
				Host:        host,
				DynamicPriv: privName,
				ConnState:   tlsState,
				ActiveRoles: activeRoles,
				WithGrant:   grantable,
			})
		}
	}
	return nil
}

func (p *UserPrivileges) isValidHash(record *UserRecord) bool {
	pwd := record.AuthenticationString
	if pwd == "" {
		return true
	}
	if authPlugin, ok := p.authPlugins[record.AuthPlugin]; ok {
		return authPlugin.ValidateAuthString(pwd)
	}
	switch record.AuthPlugin {
	case mysql.AuthNativePassword:
		if len(pwd) == mysql.PWDHashLen+1 {
			return true
		}
		logutil.BgLogger().Error("the password from the mysql.user table does not match the definition of a mysql_native_password", zap.String("user", record.User), zap.String("plugin", record.AuthPlugin), zap.Int("hash_length", len(pwd)))
		return false
	case mysql.AuthCachingSha2Password:
		if auth.IsValidHashingPasswordHash(pwd) {
			return true
		}
		logutil.BgLogger().Error("the password from the mysql.user table does not match the definition of a caching_sha2_password", zap.String("user", record.User), zap.String("plugin", record.AuthPlugin), zap.Int("hash_length", len(pwd)))
		return false
	case mysql.AuthTiDBSM3Password:
		if auth.IsValidHashingPasswordHash(pwd) {
			return true
		}
		logutil.BgLogger().Error("the password from the mysql.user table does not match the definition of a tidb_sm3_password", zap.String("user", record.User), zap.String("plugin", record.AuthPlugin), zap.Int("hash_length", len(pwd)))
		return false
	case mysql.AuthSocket:
		return true
	case mysql.AuthTiDBAuthToken:
		return true
	case mysql.AuthLDAPSimple, mysql.AuthLDAPSASL:
		return true
	}

	logutil.BgLogger().Error("user password from the mysql.user table not like a known hash format", zap.String("user", record.User), zap.String("plugin", record.AuthPlugin), zap.Int("hash_length", len(pwd)))
	return false
}

// GetUserResources gets the maximum number of connections for the current user
func (p *UserPrivileges) GetUserResources(user, host string) (int64, error) {
	if SkipWithGrant {
		return 0, nil
	}
	terror.Log(p.Handle.ensureActiveUser(context.Background(), user))
	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.connectionVerification(user, host)
	if record == nil {
		logutil.BgLogger().Error("get user privilege record fail",
			zap.String("user", user), zap.String("host", host))
		return 0, errors.New("Failed to get user record")
	}
	if p.isValidHash(record) {
		return record.MaxUserConnections, nil
	}
	return 0, errors.New("Failed to get max user connections")
}

// GetAuthPluginForConnection gets the authentication plugin used in connection establishment.
func (p *UserPrivileges) GetAuthPluginForConnection(ctx context.Context, user, host string) (string, error) {
	if SkipWithGrant {
		return mysql.AuthNativePassword, nil
	}

	terror.Log(p.Handle.ensureActiveUser(ctx, user))
	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.connectionVerification(user, host)
	if record == nil {
		return "", errors.New("Failed to get user record")
	}
	if authPlugin, ok := p.authPlugins[record.AuthPlugin]; ok {
		return authPlugin.Name, nil
	}
	switch record.AuthPlugin {
	case mysql.AuthTiDBAuthToken, mysql.AuthLDAPSASL, mysql.AuthLDAPSimple:
		return record.AuthPlugin, nil
	}

	// zero-length auth string means no password for native and caching_sha2 auth.
	// but for auth_socket it means there should be a 1-to-1 mapping between the TiDB user
	// and the OS user.
	if record.AuthenticationString == "" && record.AuthPlugin != mysql.AuthSocket {
		return "", nil
	}
	if p.isValidHash(record) {
		return record.AuthPlugin, nil
	}
	return "", errors.New("Failed to get plugin for user")
}

// MatchIdentity implements the Manager interface.
func (p *UserPrivileges) MatchIdentity(ctx context.Context, user, host string, skipNameResolve bool) (u string, h string, success bool) {
	if SkipWithGrant {
		return user, host, true
	}
	if err := p.Handle.ensureActiveUser(ctx, user); err != nil {
		logutil.BgLogger().Error("ensure user data fail",
			zap.String("user", user))
	}
	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.matchIdentity(user, host, skipNameResolve)
	if record != nil {
		return record.User, record.Host, true
	}
	return "", "", false
}

// MatchUserResourceGroupName implements the Manager interface.
func (p *UserPrivileges) MatchUserResourceGroupName(exec sqlexec.RestrictedSQLExecutor, resourceGroupName string) (u string, success bool) {
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	sql := "SELECT user FROM mysql.user WHERE json_extract(user_attributes, '$.resource_group') = %? LIMIT 1"
	rows, _, err := exec.ExecRestrictedSQL(ctx, nil, sql, resourceGroupName)
	if err != nil {
		logutil.BgLogger().Error("execute sql error", zap.String("sql", sql), zap.Error(err))
		return "", false
	}
	if len(rows) > 0 {
		return rows[0].GetString(0), true
	}
	return "", false
}

// GetUserResourceGroup implements the Manager interface.
func (p *UserPrivileges) GetUserResourceGroup(user, host string) string {
	if SkipWithGrant {
		return ""
	}
	terror.Log(p.Handle.ensureActiveUser(context.Background(), user))
	record := p.Handle.Get().connectionVerification(user, host)
	if record == nil {
		return ""
	}
	return record.ResourceGroup
}

// GetAuthWithoutVerification implements the Manager interface.
func (p *UserPrivileges) GetAuthWithoutVerification(user, host string) (success bool) {
	if SkipWithGrant {
		p.user = user
		p.host = host
		success = true
		return
	}

	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.connectionVerification(user, host)
	if record == nil {
		logutil.BgLogger().Error("get user privilege record fail",
			zap.String("user", user), zap.String("host", host))
		return
	}

	p.user = user
	p.host = record.Host
	success = true
	return
}

// VerifyResetConnectionAccount implements the Manager interface.
func (p *UserPrivileges) VerifyResetConnectionAccount(ctx context.Context, sctx sessionctx.Context, user *auth.UserIdentity) (info privilege.VerificationInfo, err error) {
	if SkipWithGrant {
		return
	}
	if err := p.Handle.ensureActiveUser(ctx, user.AuthUsername); err != nil {
		return info, err
	}
	record := p.Handle.Get().connectionVerification(user.AuthUsername, user.AuthHostname)
	if record == nil {
		return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, "YES")
	}
	info, err = p.checkAccount(user, record, sctx.GetSessionVars(), true)
	if err != nil || !record.autoLockEnabled() {
		return info, err
	}

	// The cache can lag behind failed logins. Read the committed state without
	// locking the row (the old session may hold it) or changing login counters.
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnPrivilege)
	rows, _, err := sctx.GetRestrictedSQLExecutor().ExecRestrictedSQL(ctx, nil,
		"SELECT user_attributes FROM mysql.user WHERE User = %? AND Host = %?", record.User, record.Host)
	if err != nil {
		return info, err
	}
	if len(rows) == 0 || rows[0].IsNull(0) {
		return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, "YES")
	}
	var pl PasswordLocking
	if err := pl.ParseJSON(rows[0].GetJSON(0)); err != nil {
		return info, err
	}
	// An expired lock permits reset. Leave the lock and failure count for login to clear.
	_, err = pl.CheckAutoLock(record.User, record.Host)
	return info, err
}

func checkAuthTokenClaims(claims map[string]any, record *UserRecord, tokenLife time.Duration) error {
	if sub, ok := claims[jwtRepo.SubjectKey]; !ok {
		return errors.New("lack 'sub'")
	} else if sub != record.User {
		return fmt.Errorf("Wrong 'sub': %s", sub)
	}

	if email, ok := claims[openid.EmailKey]; !ok {
		return errors.New("lack 'email'")
	} else if email != record.Email {
		return fmt.Errorf("Wrong 'email': %s", email)
	}

	now := time.Now()
	val, ok := claims[jwtRepo.IssuedAtKey]
	if !ok {
		return errors.New("lack 'iat'")
	} else if iat, ok := val.(time.Time); !ok {
		return fmt.Errorf("iat: %v is not a value of time.Time", val)
	} else if now.After(iat.Add(tokenLife)) {
		return errors.New("the token has been out of its life time")
	} else if now.Before(iat) {
		return errors.New("the token is issued at a future time")
	}

	if val, ok = claims[jwtRepo.ExpirationKey]; !ok {
		return errors.New("lack 'exp'")
	} else if exp, ok := val.(time.Time); !ok {
		return fmt.Errorf("exp: %v is not a value of time.Time", val)
	} else if now.After(exp) {
		return errors.New("the token has been expired")
	}

	// `iss` is not required if `token_issuer` is empty in `mysql.user`
	if iss, ok := claims[jwtRepo.IssuerKey]; ok && iss != record.AuthTokenIssuer {
		return fmt.Errorf("Wrong 'iss': %s", iss)
	} else if !ok && len(record.AuthTokenIssuer) > 0 {
		return errors.New("lack 'iss'")
	}

	return nil
}

// CheckPasswordExpired checks whether the password has been expired.
func (*UserPrivileges) CheckPasswordExpired(sessionVars *variable.SessionVars, record *UserRecord) (bool, error) {
	isSandBoxModeEnabled := vardef.IsSandBoxModeEnabled.Load()
	if record.PasswordExpired {
		if isSandBoxModeEnabled {
			return true, nil
		}
		return false, ErrMustChangePasswordLogin.GenWithStackByArgs()
	}
	if record.PasswordLifeTime != 0 {
		lifeTime := record.PasswordLifeTime
		if lifeTime == -1 {
			pwdLifeTimeStr, err := sessionVars.GlobalVarsAccessor.GetGlobalSysVar(vardef.DefaultPasswordLifetime)
			if err != nil {
				return false, err
			}
			lifeTime, err = strconv.ParseInt(pwdLifeTimeStr, 10, 64)
			if err != nil {
				return false, err
			}
		}
		if lifeTime > 0 && record.PasswordLastChanged.AddDate(0, 0, int(lifeTime)).Before(time.Now()) {
			if isSandBoxModeEnabled {
				return true, nil
			}
			return false, ErrMustChangePasswordLogin.GenWithStackByArgs()
		}
	}
	return false, nil
}

// GenerateAccountAutoLockErr implements the Manager interface.
func GenerateAccountAutoLockErr(failedLoginAttempts int64,
	user, host, lockTime, remainTime string) error {
	logutil.BgLogger().Error(fmt.Sprintf("Access denied for user '%s'@'%s'."+
		" Account is blocked for %s day(s) (%s day(s) remaining) due to %d "+
		"consecutive failed logins.", user, host, lockTime,
		remainTime, failedLoginAttempts))
	return ErUserAccessDeniedForUserAccountBlockedByPasswordLock.FastGenByArgs(user, host,
		lockTime, remainTime, failedLoginAttempts)
}

// VerifyAccountAutoLockInMemory implements the Manager interface.
func (p *UserPrivileges) VerifyAccountAutoLockInMemory(user string, host string) (bool, error) {
	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.matchUser(user, host)
	if record == nil {
		logutil.BgLogger().Error("get authUser privilege record fail",
			zap.String("authUser", user), zap.String("authHost", host))
		return false, ErrAccessDenied.FastGenByArgs(user, host)
	}
	return record.CheckAutoLock(user, host)
}

// IsAccountAutoLockEnabled implements the Manager interface.
func (p *UserPrivileges) IsAccountAutoLockEnabled(user string, host string) bool {
	// If the service is started using skip-grant-tables, the system ignores whether
	// to enable the automatic account locking feature after continuous login failure.
	if SkipWithGrant {
		p.user = user
		p.host = host
		return false
	}
	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.matchUser(user, host)
	return record != nil && record.autoLockEnabled()
}

// BuildSuccessPasswordLockingJSON builds success PasswordLocking JSON string.
func BuildSuccessPasswordLockingJSON(failedLoginAttempts, passwordLockTimeDays int64) string {
	return BuildPasswordLockingJSON(failedLoginAttempts, passwordLockTimeDays, "N", 0, time.Now().Format(time.UnixDate))
}

// BuildPasswordLockingJSON builds PasswordLocking JSON string.
func BuildPasswordLockingJSON(failedLoginAttempts int64,
	passwordLockTimeDays int64, autoAccountLocked string, failedLoginCount int64, autoLockedLastChanged string) string {
	var passwordLockingArray []string
	passwordLockingArray = append(passwordLockingArray, fmt.Sprintf("\"failed_login_count\": %d", failedLoginCount))
	passwordLockingArray = append(passwordLockingArray, fmt.Sprintf("\"failed_login_attempts\": %d", failedLoginAttempts))
	passwordLockingArray = append(passwordLockingArray, fmt.Sprintf("\"password_lock_time_days\": %d", passwordLockTimeDays))
	if autoAccountLocked != "" {
		passwordLockingArray = append(passwordLockingArray, fmt.Sprintf("\"auto_account_locked\": \"%s\"", autoAccountLocked))
	}
	if autoLockedLastChanged != "" {
		passwordLockingArray = append(passwordLockingArray, fmt.Sprintf("\"auto_locked_last_changed\": \"%s\"", autoLockedLastChanged))
	}

	newAttributesStr := fmt.Sprintf("{\"Password_locking\": {%s}}", strings.Join(passwordLockingArray, ","))
	return newAttributesStr
}

// checkPasswordForPlugin verifies the client-supplied `authentication` scramble
// against a single stored hash `storedHash` for a password-based auth plugin
// (mysql_native_password / caching_sha2_password / tidb_sm3_password). It is the
// single source of truth used for BOTH the primary authentication_string and the
// retained secondary (additional_password) in ConnectionVerification, so the two
// can never drift as plugins or hash handling evolve.
//
// It returns (false, nil) when storedHash is empty or the password simply does
// not match; a non-nil error indicates a malformed stored hash (the caller
// decides how to log/treat it). An unrecognized plugin returns (false, nil).
func checkPasswordForPlugin(plugin, storedHash string, salt, authentication []byte) (bool, error) {
	if len(storedHash) == 0 {
		return false, nil
	}
	switch plugin {
	case mysql.AuthNativePassword:
		hpwd, err := auth.DecodePassword(storedHash)
		if err != nil {
			return false, err
		}
		return auth.CheckScrambledPassword(salt, hpwd, authentication), nil
	case mysql.AuthCachingSha2Password, mysql.AuthTiDBSM3Password:
		return auth.CheckHashingPassword([]byte(storedHash), string(authentication), plugin)
	}
	return false, nil
}

// ConnectionVerification implements the Manager interface.
func (p *UserPrivileges) ConnectionVerification(user *auth.UserIdentity, authUser, authHost string, authentication, salt []byte, sessionVars *variable.SessionVars, authConn conn.AuthConn) (info privilege.VerificationInfo, err error) {
	if SkipWithGrant {
		p.user = authUser
		p.host = authHost
		return
	}

	hasPassword := "YES"
	if len(authentication) == 0 {
		hasPassword = "NO"
	}

	mysqlPriv := p.Handle.Get()
	record := mysqlPriv.connectionVerification(authUser, authHost)

	if record == nil {
		logutil.BgLogger().Warn("get authUser privilege record fail",
			zap.String("authUser", authUser), zap.String("authHost", authHost))
		return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
	}

	globalPriv := mysqlPriv.matchGlobalPriv(authUser, authHost)
	if globalPriv != nil {
		if !p.checkSSL(globalPriv, sessionVars.TLSConnectionState) {
			logutil.BgLogger().Warn("global priv check ssl fail",
				zap.String("authUser", authUser), zap.String("authHost", authHost))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	}

	pwd := record.AuthenticationString
	if !p.isValidHash(record) {
		return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
	}

	// If the user uses session token to log in, skip checking record.AuthPlugin.
	if user.AuthPlugin == mysql.AuthTiDBSessionToken {
		if err = sessionstates.ValidateSessionToken(authentication, authUser, authHost); err != nil {
			logutil.BgLogger().Warn("verify session token failed", zap.String("username", user.Username), zap.Error(err))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	} else if record.AuthPlugin == mysql.AuthTiDBAuthToken {
		if len(authentication) == 0 {
			logutil.BgLogger().Warn("empty authentication")
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
		tokenString := string(hack.String(authentication[:len(authentication)-1]))
		var (
			claims map[string]any
		)
		if claims, err = GlobalJWKS.checkSigWithRetry(tokenString, 1); err != nil {
			logutil.BgLogger().Warn("verify JWT failed", zap.Error(err))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
		if err = checkAuthTokenClaims(claims, record, defaultTokenLife); err != nil {
			logutil.BgLogger().Warn("check claims failed", zap.Error(err))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	} else if record.AuthPlugin == mysql.AuthLDAPSASL {
		if err = ldap.LDAPSASLAuthImpl.AuthLDAPSASL(authUser, pwd, authentication, authConn); err != nil {
			// though the pwd stores only `dn` for LDAP SASL, it could be unsafe to print it out.
			// for example, someone may alter the auth plugin name but forgot to change the password...
			logutil.BgLogger().Warn("verify through LDAP SASL failed", zap.String("username", user.Username), zap.Error(err))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	} else if record.AuthPlugin == mysql.AuthLDAPSimple {
		if err = ldap.LDAPSimpleAuthImpl.AuthLDAPSimple(authUser, pwd, authentication); err != nil {
			logutil.BgLogger().Warn("verify through LDAP Simple failed", zap.String("username", user.Username), zap.Error(err))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	} else if record.AuthPlugin == mysql.AuthSocket {
		if string(authentication) != authUser && string(authentication) != pwd {
			logutil.BgLogger().Warn("Failed socket auth", zap.String("authUser", authUser),
				zap.String("socket_user", string(authentication)),
				zap.String("authentication_string", pwd))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
	} else if authPlugin, ok := p.authPlugins[record.AuthPlugin]; ok {
		if err = p.authenticateWithPlugin(user, authentication, salt, sessionVars, authConn, authPlugin, pwd); err != nil {
			return info, err
		}
	} else if len(pwd) > 0 || len(authentication) > 0 {
		// Password-based plugins (native / caching_sha2 / sm3); non-password
		// plugins (LDAP, socket, token, extension) were handled above.
		// Deliberately reachable with an EMPTY stored primary when the client
		// supplied a password, so a secondary retained before the primary was
		// blanked can still authenticate. A passwordless login (empty primary
		// AND empty client auth) never enters here and keeps authenticating
		// via the no-password success path below.
		secondaryAccepted := false
		switch record.AuthPlugin {
		// NOTE: If the checking of the clear-text password fails, please set `info.FailedDueToWrongPassword = true`.
		case mysql.AuthNativePassword, mysql.AuthCachingSha2Password, mysql.AuthTiDBSM3Password:
			primaryOK, perr := checkPasswordForPlugin(record.AuthPlugin, pwd, salt, authentication)
			if perr != nil {
				// A malformed stored primary hash: keep the historical,
				// error-log-review-stable log lines (native warns; the hashing
				// plugins log Error and continue treating the check as failed).
				if record.AuthPlugin == mysql.AuthNativePassword {
					logutil.BgLogger().Warn("decode password string failed", zap.Error(perr))
					info.FailedDueToWrongPassword = true
					return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
				}
				logutil.BgLogger().Error("Failed to check caching_sha2_password", zap.Error(perr))
			}
			if !primaryOK {
				// MySQL-compatible dual-password fallback: try the retained
				// secondary hash with the same per-plugin routine.
				secondaryOK, _ := checkPasswordForPlugin(record.AuthPlugin, record.AdditionalAuthString, salt, authentication)
				if !secondaryOK {
					info.FailedDueToWrongPassword = true
					return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
				}
				secondaryAccepted = true
			}
		default:
			logutil.BgLogger().Warn("unknown authentication plugin", zap.String("authUser", authUser), zap.String("plugin", record.AuthPlugin))
			return info, ErrAccessDenied.FastGenByArgs(user.Username, user.Hostname, hasPassword)
		}
		if secondaryAccepted {
			// Surface fallback logins so operators can tell which accounts
			// have finished rotating and can safely DISCARD OLD PASSWORD.
			// Sampled to avoid log flooding on high-churn services that
			// are mid-rotation.
			dualPasswordFallbackLogger().Info("authenticated using retained (secondary) password",
				zap.String("auth_user", authUser),
				zap.String("auth_host", authHost),
				zap.String("auth_plugin", record.AuthPlugin))
		}
	}

	// A migrated session must remain usable even if the password expired after login.
	return p.checkAccount(user, record, sessionVars, user.AuthPlugin != mysql.AuthTiDBSessionToken)
}

func (p *UserPrivileges) checkAccount(user *auth.UserIdentity, record *UserRecord, sessionVars *variable.SessionVars, checkExpiration bool) (info privilege.VerificationInfo, err error) {
	if record.AccountLocked {
		logutil.BgLogger().Info(fmt.Sprintf("Access denied for authUser '%s'@'%s'. Account is locked.", record.User, record.Host))
		return info, errAccountHasBeenLocked.FastGenByArgs(user.Username, user.Hostname)
	}
	// Older accounts and the bootstrap root account may have no group binding.
	// An empty name keeps the session's default resource group.
	info.ResourceGroupName = record.ResourceGroup
	if checkExpiration {
		info.InSandBoxMode, err = p.CheckPasswordExpired(sessionVars, record)
	}
	return
}

// AuthSuccess is to make the permission take effect.
func (p *UserPrivileges) AuthSuccess(authUser, authHost string) {
	p.user = authUser
	p.host = authHost
}

type checkResult int

const (
	notCheck checkResult = iota
	pass
	fail
)

func (p *UserPrivileges) checkSSL(priv *globalPrivRecord, tlsState *tls.ConnectionState) bool {
	if priv.Broken {
		logutil.BgLogger().Info("ssl check failure, due to broken global_priv record",
			zap.String("user", priv.User), zap.String("host", priv.Host))
		return false
	}
	switch priv.Priv.SSLType {
	case SslTypeNotSpecified, SslTypeNone:
		return true
	case SslTypeAny:
		r := tlsState != nil
		if !r {
			logutil.BgLogger().Info("ssl check failure, require ssl but not use ssl",
				zap.String("user", priv.User), zap.String("host", priv.Host))
		}
		return r
	case SslTypeX509:
		if tlsState == nil {
			logutil.BgLogger().Info("ssl check failure, require x509 but not use ssl",
				zap.String("user", priv.User), zap.String("host", priv.Host))
			return false
		}
		hasCert := false
		for _, chain := range tlsState.VerifiedChains {
			if len(chain) > 0 {
				hasCert = true
				break
			}
		}
		if !hasCert {
			logutil.BgLogger().Info("ssl check failure, require x509 but no verified cert",
				zap.String("user", priv.User), zap.String("host", priv.Host))
		}
		return hasCert
	case SslTypeSpecified:
		if tlsState == nil {
			logutil.BgLogger().Info("ssl check failure, require subject/issuer/cipher but not use ssl",
				zap.String("user", priv.User), zap.String("host", priv.Host))
			return false
		}
		if len(priv.Priv.SSLCipher) > 0 && priv.Priv.SSLCipher != tlsutil.CipherSuiteName(tlsState.CipherSuite) {
			logutil.BgLogger().Info("ssl check failure for cipher", zap.String("user", priv.User), zap.String("host", priv.Host),
				zap.String("require", priv.Priv.SSLCipher), zap.String("given", tlsutil.CipherSuiteName(tlsState.CipherSuite)))
			return false
		}
		var (
			hasCert      = false
			matchIssuer  checkResult
			matchSubject checkResult
			matchSAN     checkResult
		)
		for _, chain := range tlsState.VerifiedChains {
			if len(chain) == 0 {
				continue
			}
			cert := chain[0]
			if len(priv.Priv.X509Issuer) > 0 {
				given := util.X509NameOnline(cert.Issuer)
				if priv.Priv.X509Issuer == given {
					matchIssuer = pass
				} else if matchIssuer == notCheck {
					matchIssuer = fail
					logutil.BgLogger().Info("ssl check failure for issuer", zap.String("user", priv.User), zap.String("host", priv.Host),
						zap.String("require", priv.Priv.X509Issuer), zap.String("given", given))
				}
			}
			if len(priv.Priv.X509Subject) > 0 {
				given := util.X509NameOnline(cert.Subject)
				if priv.Priv.X509Subject == given {
					matchSubject = pass
				} else if matchSubject == notCheck {
					matchSubject = fail
					logutil.BgLogger().Info("ssl check failure for subject", zap.String("user", priv.User), zap.String("host", priv.Host),
						zap.String("require", priv.Priv.X509Subject), zap.String("given", given))
				}
			}
			if len(priv.Priv.SANs) > 0 {
				matchOne := checkCertSAN(priv, cert, priv.Priv.SANs)
				if matchOne {
					matchSAN = pass
				} else if matchSAN == notCheck {
					matchSAN = fail
				}
			}
			hasCert = true
		}
		checkResult := hasCert && matchIssuer != fail && matchSubject != fail && matchSAN != fail
		if !checkResult && !hasCert {
			logutil.BgLogger().Info("ssl check failure, require issuer/subject/SAN but no verified cert",
				zap.String("user", priv.User), zap.String("host", priv.Host))
		}
		return checkResult
	default:
		panic(fmt.Sprintf("support ssl_type: %d", priv.Priv.SSLType))
	}
}

func checkCertSAN(priv *globalPrivRecord, cert *x509.Certificate, sans map[util.SANType][]string) (r bool) {
	r = true
	for typ, requireOr := range sans {
		var (
			unsupported bool
			given       []string
		)
		switch typ {
		case util.URI:
			for _, uri := range cert.URIs {
				given = append(given, uri.String())
			}
		case util.DNS:
			given = cert.DNSNames
		case util.IP:
			for _, ip := range cert.IPAddresses {
				given = append(given, ip.String())
			}
		default:
			unsupported = true
		}
		if unsupported {
			logutil.BgLogger().Warn("skip unsupported SAN type", zap.String("type", string(typ)),
				zap.String("user", priv.User), zap.String("host", priv.Host))
			continue
		}
		var givenMatchOne bool
		for _, req := range requireOr {
			if typ == util.URI && slices.ContainsFunc(given, func(san string) bool {
				return matchURIWithWildcard(req, san)
			}) {
				givenMatchOne = true
				break
			}
			if typ != util.URI && slices.Contains(given, req) {
				givenMatchOne = true
				break
			}
		}
		if !givenMatchOne {
			logutil.BgLogger().Info("ssl check failure for subject", zap.String("user", priv.User), zap.String("host", priv.Host),
				zap.String("require", priv.Priv.SAN), zap.Strings("given", given), zap.String("type", string(typ)))
			r = false
			return
		}
	}
	return
}

// matchURIWithWildcard matches URI SANs while allowing a required path segment
// that is exactly "*" to match one non-empty path segment.
func matchURIWithWildcard(required, given string) bool {
	if !strings.Contains(required, "*") {
		return required == given
	}
	requiredURI, err := url.Parse(required)
	if err != nil {
		return false
	}
	givenURI, err := url.Parse(given)
	if err != nil {
		return false
	}
	if requiredURI.Scheme != givenURI.Scheme ||
		requiredURI.Opaque != givenURI.Opaque ||
		(requiredURI.User == nil) != (givenURI.User == nil) ||
		requiredURI.User.String() != givenURI.User.String() ||
		requiredURI.Host != givenURI.Host ||
		requiredURI.OmitHost != givenURI.OmitHost ||
		requiredURI.ForceQuery != givenURI.ForceQuery ||
		requiredURI.RawQuery != givenURI.RawQuery ||
		requiredURI.EscapedFragment() != givenURI.EscapedFragment() {
		return false
	}
	requiredSegments := strings.Split(requiredURI.EscapedPath(), "/")
	givenSegments := strings.Split(givenURI.EscapedPath(), "/")
	if len(requiredSegments) != len(givenSegments) {
		return false
	}
	for i := range requiredSegments {
		if requiredSegments[i] == "*" {
			if givenSegments[i] == "" {
				return false
			}
			continue
		}
		if requiredSegments[i] != givenSegments[i] {
			return false
		}
	}
	return true
}

// DBIsVisible implements the Manager interface.
func (p *UserPrivileges) DBIsVisible(activeRoles []*auth.RoleIdentity, db string) bool {
	if SkipWithGrant {
		return true
	}
	// If SEM is enabled, respect hard rules about certain schemas being invisible
	// Before checking if the user has permissions granted to them.
	if sem.IsEnabled() && !p.RequestDynamicVerification(activeRoles, "RESTRICTED_TABLES_ADMIN", false) {
		if sem.IsInvisibleSchema(db) {
			return false
		}
	}
	mysqlPriv := p.Handle.Get()
	if mysqlPriv.dbIsVisible(p.user, p.host, db, true) {
		return true
	}
	allRoles := mysqlPriv.FindAllUserEffectiveRoles(p.user, p.host, activeRoles)
	for _, role := range allRoles {
		if mysqlPriv.dbIsVisible(role.Username, role.Hostname, db, true) {
			return true
		}
	}
	return false
}

// UserPrivilegesTable implements the Manager interface.
func (p *UserPrivileges) UserPrivilegesTable(activeRoles []*auth.RoleIdentity, user, host string) [][]types.Datum {
	mysqlPriv := p.Handle.Get()
	return mysqlPriv.UserPrivilegesTable(activeRoles, user, host)
}

// ShowGrants implements privilege.Manager ShowGrants interface.
func (p *UserPrivileges) ShowGrants(ctx context.Context, sctx sessionctx.Context, user *auth.UserIdentity, roles []*auth.RoleIdentity) (grants []string, err error) {
	if SkipWithGrant {
		return nil, ErrNonexistingGrant.GenWithStackByArgs("root", "%")
	}
	u := user.Username
	h := user.Hostname
	if len(user.AuthUsername) > 0 && len(user.AuthHostname) > 0 {
		u = user.AuthUsername
		h = user.AuthHostname
	}
	if err := p.Handle.ensureActiveUser(ctx, u); err != nil {
		return nil, err
	}
	mysqlPrivilege := p.Handle.Get()
	grants = mysqlPrivilege.showGrants(sctx, u, h, roles)
	if len(grants) == 0 {
		err = ErrNonexistingGrant.GenWithStackByArgs(u, h)
	}

	return
}

// grantAccountOf returns the account whose grants user owns. An anonymous
// account matched at login has an empty AuthUsername, so the login name in
// Username must not be used for it.
func grantAccountOf(user *auth.UserIdentity) (string, string) {
	if user != nil && user.AuthHostname != "" {
		return user.AuthUsername, user.AuthHostname
	}
	return auth.GetUserAndHostName(user)
}

// FetchColumnPrivileges implements privilege.Manager interface.
func (p *UserPrivileges) FetchColumnPrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error) {
	if SkipWithGrant {
		return nil, ErrNonexistingGrant.GenWithStackByArgs("root", "%")
	}

	mysqlPrivilege := p.Handle.Get()
	var err error
	users := make([]string, 0, 1)
	hosts := make([]string, 0, 1)

	u, h := grantAccountOf(user)
	if user == nil || p.RequestVerification(sctx.GetSessionVars().ActiveRoles, "mysql", "columns_priv", "", mysql.SelectPriv) &&
		p.RequestVerification(sctx.GetSessionVars().ActiveRoles, "mysql", "tables_priv", "", mysql.SelectPriv) {
		// Enumerating all accounts needs the grants of users that are not cached.
		if mysqlPrivilege, err = p.Handle.GetFull(); err != nil {
			return nil, err
		}
		mysqlPrivilege.user.Ascend(func(item itemUser) bool {
			for _, u := range item.data {
				users = append(users, u.User)
				hosts = append(hosts, u.Host)
			}
			return true
		})
	} else {
		users = append(users, u)
		hosts = append(hosts, h)
	}

	return mysqlPrivilege.fetchColumnPrivileges(users, hosts), nil
}

// FetchTablePrivileges implements privilege.Manager interface.
func (p *UserPrivileges) FetchTablePrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error) {
	if SkipWithGrant {
		return nil, ErrNonexistingGrant.GenWithStackByArgs("root", "%")
	}

	mysqlPrivilege := p.Handle.Get()
	var err error
	users := make([]string, 0, 1)
	hosts := make([]string, 0, 1)

	u, h := grantAccountOf(user)
	if user == nil || p.RequestVerification(sctx.GetSessionVars().ActiveRoles, "mysql", "tables_priv", "", mysql.SelectPriv) {
		// Enumerating all accounts needs the grants of users that are not cached.
		if mysqlPrivilege, err = p.Handle.GetFull(); err != nil {
			return nil, err
		}
		mysqlPrivilege.user.Ascend(func(item itemUser) bool {
			for _, u := range item.data {
				users = append(users, u.User)
				hosts = append(hosts, u.Host)
			}
			return true
		})
	} else {
		users = append(users, u)
		hosts = append(hosts, h)
	}

	return mysqlPrivilege.fetchTablePrivileges(users, hosts), nil
}

// FetchSchemaPrivileges implements privilege.Manager interface.
func (p *UserPrivileges) FetchSchemaPrivileges(sctx sessionctx.Context, user *auth.UserIdentity) ([][]types.Datum, error) {
	if SkipWithGrant {
		return nil, ErrNonexistingGrant.GenWithStackByArgs("root", "%")
	}

	mysqlPrivilege := p.Handle.Get()
	var err error
	users := make([]string, 0, 1)
	hosts := make([]string, 0, 1)

	u, h := grantAccountOf(user)
	if user == nil || p.RequestVerification(sctx.GetSessionVars().ActiveRoles, "mysql", "db", "", mysql.SelectPriv) {
		// Enumerating all accounts needs the grants of users that are not cached.
		if mysqlPrivilege, err = p.Handle.GetFull(); err != nil {
			return nil, err
		}
		mysqlPrivilege.user.Ascend(func(item itemUser) bool {
			for _, u := range item.data {
				users = append(users, u.User)
				hosts = append(hosts, u.Host)
			}
			return true
		})
	} else {
		users = append(users, u)
		hosts = append(hosts, h)
	}

	return mysqlPrivilege.fetchSchemaPrivileges(users, hosts), nil
}

// ActiveRoles implements privilege.Manager ActiveRoles interface.
func (p *UserPrivileges) ActiveRoles(ctx context.Context, sctx sessionctx.Context, roleList []*auth.RoleIdentity) (bool, string) {
	if SkipWithGrant {
		return true, ""
	}
	u := p.user
	h := p.host
	for _, r := range roleList {
		ok := findRole(ctx, p.Handle, u, h, r)
		if !ok {
			logutil.BgLogger().Error("find role failed", zap.Stringer("role", r))
			return false, r.String()
		}
	}
	sctx.GetSessionVars().ActiveRoles = roleList
	return true, ""
}

// FindEdge implements privilege.Manager FindRelationship interface.
func (p *UserPrivileges) FindEdge(ctx context.Context, role *auth.RoleIdentity, user *auth.UserIdentity) bool {
	if SkipWithGrant {
		return false
	}
	ok := findRole(ctx, p.Handle, user.Username, user.Hostname, role)
	if !ok {
		logutil.BgLogger().Error("find role failed", zap.Stringer("role", role))
		return false
	}
	return true
}

// GetDefaultRoles returns all default roles for certain user.
func (p *UserPrivileges) GetDefaultRoles(ctx context.Context, user, host string) []*auth.RoleIdentity {
	if SkipWithGrant {
		return make([]*auth.RoleIdentity, 0, 10)
	}
	terror.Log(p.Handle.ensureActiveUser(ctx, user))
	mysqlPrivilege := p.Handle.Get()
	ret := mysqlPrivilege.getDefaultRoles(user, host)
	return ret
}

// GetAllRoles return all roles of user.
func (p *UserPrivileges) GetAllRoles(user, host string) []*auth.RoleIdentity {
	if SkipWithGrant {
		return make([]*auth.RoleIdentity, 0, 10)
	}

	mysqlPrivilege := p.Handle.Get()
	return mysqlPrivilege.getAllRoles(user, host)
}

// IsDynamicPrivilege returns true if the DYNAMIC privilege is built-in or has been registered by a plugin
func (p *UserPrivileges) IsDynamicPrivilege(privName string) bool {
	privNameInUpper := strings.ToUpper(privName)
	return slices.Contains(dynamicPrivs, privNameInUpper)
}

// RegisterDynamicPrivilege is used by plugins to add new privileges to TiDB
func RegisterDynamicPrivilege(privName string) error {
	if len(privName) == 0 {
		return errors.New("privilege name should not be empty")
	}

	privNameInUpper := strings.ToUpper(privName)
	if len(privNameInUpper) > 32 {
		return errors.New("privilege name is longer than 32 characters")
	}
	dynamicPrivLock.Lock()
	defer dynamicPrivLock.Unlock()
	if slices.Contains(dynamicPrivs, privNameInUpper) {
		return errors.New("privilege is already registered")
	}
	dynamicPrivs = append(dynamicPrivs, privNameInUpper)
	return nil
}

// GetDynamicPrivileges returns the list of registered DYNAMIC privileges
// for use in meta data commands (i.e. SHOW PRIVILEGES)
func GetDynamicPrivileges() []string {
	dynamicPrivLock.Lock()
	defer dynamicPrivLock.Unlock()

	privCopy := make([]string, len(dynamicPrivs))
	copy(privCopy, dynamicPrivs)
	return privCopy
}

// RemoveDynamicPrivilege is used for test only
func RemoveDynamicPrivilege(privName string) bool {
	privNameInUpper := strings.ToUpper(privName)
	dynamicPrivLock.Lock()
	defer dynamicPrivLock.Unlock()
	for idx, priv := range dynamicPrivs {
		if privNameInUpper == priv {
			dynamicPrivs = slices.Delete(dynamicPrivs, idx, idx+1)
			return true
		}
	}
	return false
}

func init() {
	extension.RegisterDynamicPrivilege = RegisterDynamicPrivilege
	extension.RemoveDynamicPrivilege = RemoveDynamicPrivilege
}

// PasswordLocking is the User_attributes->>"$.Password_locking".
// It records information about failed-login tracking and temporary account locking.
type PasswordLocking struct {
	FailedLoginCount      int64
	PasswordLockTimeDays  int64
	AutoAccountLocked     bool
	AutoLockedLastChanged int64
	FailedLoginAttempts   int64
}

// MySQL requires both FAILED_LOGIN_ATTEMPTS and PASSWORD_LOCK_TIME to be
// nonzero for failed-login tracking and temporary account locking.
// https://dev.mysql.com/doc/refman/8.0/en/create-user.html
func (pl *PasswordLocking) autoLockEnabled() bool {
	return pl.FailedLoginAttempts != 0 && pl.PasswordLockTimeDays != 0
}

// CheckAutoLock reports whether the account is marked as locked and returns
// an error if the lock is still in effect. Both cached and stored records use it.
func (pl *PasswordLocking) CheckAutoLock(user, host string) (bool, error) {
	if !pl.AutoAccountLocked {
		return false, nil
	}
	days := pl.PasswordLockTimeDays
	if days == -1 {
		return true, GenerateAccountAutoLockErr(pl.FailedLoginAttempts, user, host, "unlimited", "unlimited")
	}
	elapsed := time.Now().Unix() - pl.AutoLockedLastChanged
	if elapsed > days*24*60*60 {
		return true, nil
	}
	remaining := int64(math.Ceil(float64(days) - float64(elapsed)/(24*60*60)))
	return true, GenerateAccountAutoLockErr(pl.FailedLoginAttempts, user, host, strconv.FormatInt(days, 10), strconv.FormatInt(remaining, 10))
}

// ParseJSON parses information about PasswordLocking.
func (pl *PasswordLocking) ParseJSON(passwordLockingJSON types.BinaryJSON) error {
	var err error

	pl.FailedLoginAttempts, err =
		extractInt64FromJSON(passwordLockingJSON, "$.Password_locking.failed_login_attempts")
	if err != nil {
		return err
	}
	pl.FailedLoginAttempts = min(pl.FailedLoginAttempts, math.MaxInt16)
	pl.FailedLoginAttempts = max(pl.FailedLoginAttempts, 0)

	pl.PasswordLockTimeDays, err =
		extractInt64FromJSON(passwordLockingJSON, "$.Password_locking.password_lock_time_days")
	if err != nil {
		return err
	}
	pl.PasswordLockTimeDays = min(pl.PasswordLockTimeDays, math.MaxInt16)
	pl.PasswordLockTimeDays = max(pl.PasswordLockTimeDays, -1)

	pl.FailedLoginCount, err =
		extractInt64FromJSON(passwordLockingJSON, "$.Password_locking.failed_login_count")
	if err != nil {
		return err
	}

	pl.AutoLockedLastChanged, err =
		extractTimeUnixFromJSON(passwordLockingJSON, "$.Password_locking.auto_locked_last_changed")
	if err != nil {
		return err
	}

	pl.AutoAccountLocked, err =
		extractBoolFromJSON(passwordLockingJSON, "$.Password_locking.auto_account_locked")
	if err != nil {
		return err
	}
	return nil
}

func extractInt64FromJSON(json types.BinaryJSON, pathExpr string) (val int64, err error) {
	jsonPath, err := types.ParseJSONPathExpr(pathExpr)
	if err != nil {
		return 0, err
	}
	if BJ, found := json.Extract([]types.JSONPathExpression{jsonPath}); found {
		return BJ.GetInt64(), nil
	}
	return 0, nil
}

func extractTimeUnixFromJSON(json types.BinaryJSON, pathExpr string) (int64, error) {
	jsonPath, err := types.ParseJSONPathExpr(pathExpr)
	if err != nil {
		return -1, err
	}
	if BJ, found := json.Extract([]types.JSONPathExpression{jsonPath}); found {
		value, err := BJ.Unquote()
		if err != nil {
			return -1, err
		}
		t, err := time.ParseInLocation(time.UnixDate, value, time.Local)
		if err != nil {
			return -1, err
		}
		return t.Unix(), nil
	}
	return 0, nil
}

func extractBoolFromJSON(json types.BinaryJSON, pathExpr string) (bool, error) {
	jsonPath, err := types.ParseJSONPathExpr(pathExpr)
	if err != nil {
		return false, err
	}
	if BJ, found := json.Extract([]types.JSONPathExpression{jsonPath}); found {
		value, err := BJ.Unquote()
		if err != nil {
			return false, err
		}
		if value == "Y" {
			return true, nil
		}
	}
	return false, nil
}
