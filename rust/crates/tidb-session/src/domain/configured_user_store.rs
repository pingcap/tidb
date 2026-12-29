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

//! The deployable SQL node's `mysql.user` table: startup account
//! provisioning plus the login path that verifies against it.
//!
//! The account rows themselves live in the shared
//! [`PrivilegeRegistry`][tidb_privilege::PrivilegeRegistry] -- the
//! same one `CREATE USER`/`GRANT`/`DROP USER` write and `SHOW GRANTS` reads,
//! exactly as Go has ONE `mysql.user` holding both the
//! `authentication_string` and the privilege columns. This file's strict TSV
//! is therefore only a *provisioning* format (the operator's initial rows),
//! not a separate, immutable catalog: an account `CREATE USER ... IDENTIFIED
//! BY` adds at runtime can log in immediately, and one `DROP USER` removes
//! can no longer log in at all. Process-wide skip-grant-table is the explicit
//! recovery exception: it retains this registry as statement storage but
//! admits the requested identity without reading a row or checking a secret.

use std::collections::HashSet;
use std::sync::Arc;

use tidb_privilege::connection_verification::VerificationError;
use tidb_privilege::{AccountLockout, PrivilegeRegistry};
use crate::GlobalSysvars;

use crate::domain::native_password::NativePasswordHash;
use crate::domain::secure_transport::{SecureTransportError, SecureTransportPolicy, TransportKind};

/// The plugin of a login that names none, and of skip-grant mode.
const DEFAULT_AUTH_PLUGIN: &str = tidb_mysql::consts::AuthNativePassword;

/// Canonical identity established after either ordinary account/password
/// verification or the validated process-wide skip-grant-table admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthenticatedIdentity {
    username: String,
    host: String,
    auth_plugin: String,
    in_sandbox_mode: bool,
    privilege_bypassed: bool,
    /// Domain's internal system-session pool admission. Go's internal
    /// sessions never enter the server's client list, so they never appear
    /// in `SHOW PROCESSLIST`.
    internal: bool,
}

/// Proof that the process-wide secure-transport gate admitted this socket.
///
/// The fields are deliberately private: the MySQL connection owner obtains
/// this value before any auth-plugin exchange, then hands the same decision
/// back to the account verifier so the live global policy is read exactly
/// once, in Go's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportAdmission {
    secure_for_account_policy: bool,
    verified_client_certificate: bool,
    tls_peer: Option<tidb_privilege::TlsPeerIdentity>,
}

impl TransportAdmission {
    /// Whether the client presented a verified certificate; counts only over a
    /// secure transport.
    pub fn with_verified_client_certificate(mut self, verified: bool) -> Self {
        self.verified_client_certificate = self.secure_for_account_policy && verified;
        self
    }
    /// The client's certificate identity, kept only with a verified certificate.
    pub fn with_tls_peer(
        mut self,
        peer: Option<tidb_privilege::TlsPeerIdentity>,
    ) -> Self {
        self.tls_peer = if self.verified_client_certificate {
            peer
        } else {
            None
        };
        self
    }
}

/// Why [`ConfiguredUserStore::authenticate_native`] refused a login. Go's
/// `pkg/privilege/privileges.ConnectionVerification` checks
/// `record.AccountLocked` BEFORE comparing the password (`privileges.go`
/// around line 762) and reports a distinct errno for it,
/// `mysql.ErrAccountHasBeenLocked` (3118, `"Access denied for user '%s'@'%s'.
/// Account is locked."`), rather than the generic `ErrAccessDenied` (1045) a
/// bad password or unknown user gets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthenticationFailure {
    /// The account exists and is locked -- `ACCOUNT LOCK`, or a ROLE (which
    /// Go stores as a locked account with no password). Errno 3118.
    AccountLocked,
    /// Unknown user/host, or a known unlocked account whose password did
    /// not match. Errno 1045; deliberately indistinguishable from each
    /// other, matching Go's account-existence-hiding behavior.
    AccessDenied,
    /// The account auto-locked itself after `FAILED_LOGIN_ATTEMPTS`
    /// consecutive wrong passwords and is still inside its
    /// `PASSWORD_LOCK_TIME` window. Errno 3955, distinct from both of the
    /// above -- Go's message names the remaining lock time, so this is the
    /// one failure that tells the client something specific.
    AutoLocked(AccountLockout),
    /// The account's password has expired and the server refuses expired
    /// logins (`disconnect_on_expired_password`, Go's default). Errno 1862.
    PasswordExpired,
    /// The process-wide `require_secure_transport` is ON and the connection
    /// is plaintext TCP -- Go's `conn.go:669` gate, which fires BEFORE any
    /// account is looked up, so it is the one failure that does not depend
    /// on who the client claims to be. Errno 3159.
    SecureTransportRequired,
    /// Authoritative login tracking could not complete its storage transaction.
    Storage(tidb_terror::MysqlError),
}

impl From<VerificationError> for AuthenticationFailure {
    fn from(error: VerificationError) -> Self {
        match error {
            VerificationError::AccessDenied => Self::AccessDenied,
            VerificationError::AccountLocked => Self::AccountLocked,
            VerificationError::PasswordExpired => Self::PasswordExpired,
        }
    }
}

impl AuthenticatedIdentity {
    /// Identity used by Domain's internal system-session pool. Go's
    /// `SysSessionPool` runs restricted internal SQL without a client login.
    pub fn internal() -> Self {
        Self {
            username: "root".to_owned(),
            host: "%".to_owned(),
            in_sandbox_mode: false,
            privilege_bypassed: true,
            internal: true,
            auth_plugin: DEFAULT_AUTH_PLUGIN.to_owned(),
        }
    }

    /// Whether this admission came from Domain's internal system-session
    /// pool rather than a client login.
    #[must_use]
    pub fn is_internal(&self) -> bool {
        self.internal
    }

    /// Canonical matched username for ordinary authentication, or the
    /// requested username retained by skip-grant admission.
    #[must_use]
    pub fn username(&self) -> &str {
        &self.username
    }

    /// Canonical matched host pattern for ordinary authentication, or the
    /// presented peer host retained by skip-grant admission.
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Go `ConnectionVerification`: the verified account plugin, or the
    /// native-plugin handoff used for bypass admission.
    #[must_use]
    pub fn auth_plugin(&self) -> &str {
        &self.auth_plugin
    }

    /// Whether this login was admitted with an EXPIRED password and must
    /// therefore start in sandbox mode -- Go's `ConnectionVerification`
    /// returning `info.InSandBoxMode`, which `session.Auth` turns into
    /// `EnableSandBoxMode()`.
    #[must_use]
    pub const fn in_sandbox_mode(&self) -> bool {
        self.in_sandbox_mode
    }

    /// The same account, whose session starts outside the sandbox.
    #[must_use]
    pub fn out_of_sandbox(self) -> Self {
        Self { in_sandbox_mode: false, ..self }
    }

    /// Whether startup enabled TiDB's process-wide skip-grant-table policy
    /// for this login. Both privilege-enforcing front-end session factories
    /// (pipeline and cluster) carry this admission fact into the statement
    /// authorization layer.
    #[must_use]
    pub const fn privilege_bypassed(&self) -> bool {
        self.privilege_bypassed
    }
}

/// The live `mysql.user` table, plus the login verifier that reads it.
///
/// Cheaply cloneable: every clone is the SAME table (the registry is an
/// `Arc`-shared map), which is what lets the wire front end's authenticator
/// and the session factory's `CREATE USER`/`GRANT` executor be one store.
#[derive(Clone)]
pub struct ConfiguredUserStore {
    login_storage: Arc<tidb_goruntime::sync::RwLock<Option<Arc<dyn LoginPolicyStorage>>>>,
    accounts: PrivilegeRegistry,
    /// The shared `SET GLOBAL`-scope sysvar table, so a `default_password_lifetime`
    /// a session sets is what this login path reads back for the NEXT login
    /// (Go reads the same one process-wide `GlobalVarsAccessor`). Starts as
    /// this store's own private table until [`Self::with_global_vars`]
    /// points it at the one the session factory shares.
    global_vars: GlobalSysvars,
    /// Immutable startup policy corresponding to Go's process-global
    /// `privileges.SkipWithGrant` switch.
    skip_with_grant: bool,
}

/// Where login-failure accounting is persisted (Go's
/// `mysql.user.User_attributes` updates).
pub trait LoginPolicyStorage: Send + Sync {
    /// Records `action` for `user`@`host`.
    fn apply(
        &self,
        user: &str,
        host: &str,
        action: tidb_privilege::LoginPolicyAction,
    ) -> Result<(), AuthenticationFailure>;

    /// The committed `Password_locking` of `user`@`host`, read without
    /// locking the row; `None` when the account or its attributes are gone.
    fn password_locking(
        &self,
        user: &str,
        host: &str,
    ) -> Result<Option<tidb_privilege::PasswordLocking>, tidb_terror::MysqlError>;
}

impl ConfiguredUserStore {
    /// Installs where login failures are recorded.
    pub fn attach_login_storage(&self, storage: Arc<dyn LoginPolicyStorage>) {
        *self
            .login_storage
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(storage);
    }

    fn login_storage(&self) -> Option<Arc<dyn LoginPolicyStorage>> {
        self.login_storage
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn apply_login_policy(
        &self,
        user: &str,
        host: &str,
        action: tidb_privilege::LoginPolicyAction,
    ) -> Result<(), AuthenticationFailure> {
        use tidb_privilege::LoginPolicyAction;
        let Some(mut cached) = self
            .accounts
            .password_locking(user, host)
            .filter(|policy| policy.auto_lock_enabled())
        else {
            return Ok(());
        };
        if let Some(storage) = self.login_storage() {
            // Go consults the cache before opening the unlock transaction. The
            // post-password operations always read the authoritative locked row.
            if action == LoginPolicyAction::Verify {
                let was_locked = cached.auto_account_locked;
                action
                    .apply(&mut cached, user, host, self.accounts.clock().now_unix())
                    .map_err(AuthenticationFailure::AutoLocked)?;
                if !was_locked {
                    return Ok(());
                }
            }
            return storage.apply(user, host, action);
        }
        match action {
            LoginPolicyAction::Verify => self.accounts.verify_account_auto_lock(user, host),
            LoginPolicyAction::Failure => self.accounts.record_failed_login(user, host),
            LoginPolicyAction::Success => self.accounts.clear_failed_login_count(user, host),
        }
        .map_err(AuthenticationFailure::AutoLocked)
    }

    /// An account table from strict TSV text, one `mysql.user` row per
    /// record: a test fixture's accounts, which
    /// [`crate::domain::cluster_session_node::provision_accounts`] makes the
    /// store's own.
    ///
    /// A record's stored hash must be a strict `*40HEX` stage-two value or
    /// EMPTY, the latter provisioning a passwordless account exactly as
    /// `CREATE USER 'u'@'%'` without `IDENTIFIED BY` does (captured: Go
    /// leaves `authentication_string` empty for such an account).
    pub fn parse(contents: &str) -> Result<Self, ConfiguredUserStoreError> {
        if contents.is_empty() {
            return Err(ConfiguredUserStoreError::EmptyStore);
        }

        let mut seen = HashSet::new();
        let mut provisioned = Vec::new();
        for (index, line) in contents.lines().enumerate() {
            let line_number = index + 1;
            let fields: Vec<_> = line.split('\t').collect();
            if fields.len() != 4 || fields[0].is_empty() || fields[1].is_empty() {
                return Err(ConfiguredUserStoreError::MalformedRecord { line: line_number });
            }
            if fields[2] != DEFAULT_AUTH_PLUGIN {
                return Err(ConfiguredUserStoreError::UnsupportedPlugin { line: line_number });
            }
            if fields.iter().any(|field| {
                field
                    .as_bytes()
                    .iter()
                    .any(|byte| matches!(byte, b'\r' | b'\n' | b'\0'))
            }) {
                return Err(ConfiguredUserStoreError::MalformedRecord { line: line_number });
            }

            let duplicate_key = (fields[0].to_owned(), fields[1].to_owned());
            if !seen.insert(duplicate_key) {
                return Err(ConfiguredUserStoreError::DuplicateIdentity { line: line_number });
            }
            if !fields[3].is_empty() && NativePasswordHash::parse(fields[3]).is_err() {
                return Err(ConfiguredUserStoreError::InvalidPasswordHash { line: line_number });
            }
            provisioned.push((
                fields[0].to_owned(),
                fields[1].to_owned(),
                fields[3].to_owned(),
            ));
        }
        if provisioned.is_empty() {
            return Err(ConfiguredUserStoreError::EmptyStore);
        }

        // The file IS this node's bootstrap, so the table holds exactly the
        // accounts it lists: a node whose file omits `root`@`%` has no root
        // row, and therefore no implicitly passwordless root login.
        Ok(Self {
            accounts: PrivilegeRegistry::bootstrapped_from(provisioned),
            global_vars: GlobalSysvars::new(),
            skip_with_grant: false,
            login_storage: Arc::new(tidb_goruntime::sync::RwLock::new(None)),
        })
    }

    /// Adopts an already-populated account table as this store's own.
    ///
    /// The TSV file is one way to provision the rows; a cluster whose
    /// `mysql.*` a Go TiDB already wrote is another
    /// ([`tidb_privilege::load::registry_from_cluster`]). Both end at the
    /// same live table, so the login path, `CREATE USER`, and `SHOW GRANTS`
    /// cannot tell which one filled it.
    #[must_use]
    pub fn from_accounts(accounts: PrivilegeRegistry) -> Self {
        Self {
            accounts,
            global_vars: GlobalSysvars::new(),
            skip_with_grant: false,
            login_storage: Arc::new(tidb_goruntime::sync::RwLock::new(None)),
        }
    }

    /// Creates the deliberately empty account storage used only by a server
    /// admitted under skip-grant-table.
    ///
    /// Go does not load privilege tables in this recovery mode. The registry
    /// still exists so administrative statements have a real storage owner,
    /// but startup neither needs nor fabricates an account row.
    #[must_use]
    pub fn empty_for_skip_grant_table() -> Self {
        Self::from_accounts(PrivilegeRegistry::bootstrapped_from([])).with_skip_grant_table(true)
    }

    /// Applies TiDB's process-wide skip-grant-table identity policy.
    ///
    /// The policy is fixed before the store is shared with a listener. Login
    /// and every session opened from it therefore observe one startup value.
    #[must_use]
    pub fn with_skip_grant_table(mut self, enabled: bool) -> Self {
        self.skip_with_grant = enabled;
        self
    }

    /// The live account table, to be shared with the session factory so that
    /// `CREATE USER`/`DROP USER` and the login path see one set of rows.
    ///
    /// Also the handle a [`tidb_domain_core::cluster_privileges::load_privilege_in_loop`]
    /// publishes into: because every clone shares the same underlying
    /// `Mutex`es, a reload thread given this clone keeps this store (and
    /// every other clone) current without either side holding the other.
    #[must_use]
    pub fn accounts(&self) -> PrivilegeRegistry {
        self.accounts.clone()
    }

    /// The `SET GLOBAL`-scope sysvar table this store's login path reads
    /// `default_password_lifetime` from, to be shared with the session
    /// factory ([`crate::domain::pipeline_session::PipelineSessionFactory`]) so a
    /// `SET GLOBAL default_password_lifetime = n` on one connection is what
    /// the NEXT connection's login sees.
    #[must_use]
    pub fn global_vars(&self) -> GlobalSysvars {
        self.global_vars.clone()
    }

    /// Points this store's login path at the session factory's shared
    /// GLOBAL-scope sysvar table instead of its own private one, so
    /// `default_password_lifetime` is one setting rather than two.
    #[must_use]
    pub fn with_global_vars(mut self, global_vars: GlobalSysvars) -> Self {
        self.global_vars = global_vars;
        self
    }

    /// Returns the number of account rows currently in the table.
    #[must_use]
    pub fn len(&self) -> usize {
        self.accounts.accounts().len()
    }

    /// Returns whether the table has no account rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `session.MatchIdentity`'s read of the global `skip_name_resolve`.
    fn skip_name_resolve(&self) -> bool {
        self.global_vars
            .get("skip_name_resolve")
            .is_ok_and(|value| value.eq_ignore_ascii_case("ON") || value == "1")
    }

    /// Go `session.MatchIdentity` (`UserPrivileges.MatchIdentity`): the
    /// stored account a user logs in as from `remote_host`, `None` when no
    /// account matches; in skip-grant mode the requested user and host.
    #[must_use]
    pub fn match_identity_account(&self, username: &str, remote_host: &str) -> Option<(String, String)> {
        if self.skip_with_grant {
            return Some((username.to_owned(), remote_host.to_owned()));
        }
        // Go `MatchIdentity`'s `ensureActiveUser`; a load that fails leaves
        // the user unmatched.
        self.accounts.log_ensure_active_user(username);
        self.accounts.match_identity(username, remote_host, self.skip_name_resolve(), lookup_addr)
    }

    /// Go `UserPrivileges.VerifyResetConnectionAccount`: checks the locks and
    /// the password expiration of the exact account authenticated at login,
    /// since COM_RESET_CONNECTION supplies no password. Matching the client's
    /// host again could select a different account.
    ///
    /// # Errors
    ///
    /// The account is gone or locked, or its password expired.
    pub fn verify_reset_connection_account(
        &self,
        current: &AuthenticatedIdentity,
    ) -> Result<AuthenticatedIdentity, AuthenticationFailure> {
        if self.skip_with_grant {
            return Ok(current.clone());
        }
        let (user, host) = (current.username(), current.host());
        self.accounts.ensure_active_user(user).map_err(AuthenticationFailure::Storage)?;
        if self.accounts.plugin(user, host).is_none() {
            return Err(AuthenticationFailure::AccessDenied);
        }
        let (info, checked) = self.privilege_manager().check_account(user, host, self.default_password_lifetime(), true);
        checked?;
        let auto_lock_enabled =
            self.accounts.password_locking(user, host).is_some_and(|locking| locking.auto_lock_enabled());
        if auto_lock_enabled {
            // The cache can lag behind failed logins. Read the committed
            // state without locking the row (the old session may hold it) or
            // changing login counters.
            let locking = match self.login_storage() {
                Some(storage) => storage.password_locking(user, host).map_err(AuthenticationFailure::Storage)?,
                None => self.accounts.password_locking(user, host),
            }
            .ok_or(AuthenticationFailure::AccessDenied)?;
            // An expired lock permits reset. Leave the lock and failure count
            // for login to clear.
            locking
                .check_auto_lock(user, host, self.accounts.clock().now_unix())
                .map_err(AuthenticationFailure::AutoLocked)?;
        }
        Ok(AuthenticatedIdentity { in_sandbox_mode: info.in_sandbox_mode, ..current.clone() })
    }

    /// Go reads the global `default_password_lifetime` for an account whose
    /// own `Password_lifetime` is NULL. The variable is an integer, so an
    /// admitted value always parses; any other is 0, "no cluster-wide
    /// expiry".
    fn default_password_lifetime(&self) -> i64 {
        self.global_vars
            .get("default_password_lifetime")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0)
    }

    /// Go's `privilege.Manager` before it has a user.
    fn privilege_manager(&self) -> tidb_privilege::UserPrivileges<'_> {
        tidb_privilege::UserPrivileges {
            user: "",
            host: "",
            handle: &self.accounts,
            auth_plugin: None,
            extension_access_check_funcs: &[],
        }
    }

    /// Go `MatchIdentity` + `AuthPluginForUser` (`GetAuthPluginForConnection`),
    /// which `checkAuthPlugin` (`server/conn.go:939`) reads before any auth
    /// exchange: `None` when no account matches the user and host -- Go
    /// answers 1045 at once -- else the plugin the connection is switched to,
    /// empty for "no user plugin set, assuming MySQL Native Password". In
    /// skip-grant mode every request is native password.
    #[must_use]
    pub fn match_identity(&self, username: &str, remote_host: &str) -> Option<String> {
        if self.skip_with_grant {
            return Some(DEFAULT_AUTH_PLUGIN.to_owned());
        }
        let (user, host) = self.match_identity_account(username, remote_host)?;
        let (authentication_string, plugin, _) = self.accounts.login_credentials(&user, &host)?;
        Some(
            tidb_privilege::get_auth_plugin_for_connection(&plugin, &authentication_string)
                .to_owned(),
        )
    }

    /// Go `UserPrivileges.GetUserResources`: the `max_user_connections` of
    /// the account `user` / `host` logs in as (`connectionVerification`),
    /// 0 in skip-grant mode.
    ///
    /// # Errors
    ///
    /// Go's: no account matches, or its stored hash is not its plugin's.
    pub fn get_user_resources(&self, user: &str, host: &str) -> Result<i64, String> {
        if self.skip_with_grant {
            return Ok(0);
        }
        self.accounts.log_ensure_active_user(user);
        let Some((authentication_string, plugin, max_user_connections)) = self
            .accounts
            .user_resources(user, host)
        else {
            tidb_logutil::bg_logger().error(
                "get user privilege record fail",
                &[
                    tidb_log::Field::new("user", tidb_log::Value::Str(user.to_owned())),
                    tidb_log::Field::new("host", tidb_log::Value::Str(host.to_owned())),
                ],
            );
            return Err("Failed to get user record".to_owned());
        };
        if tidb_privilege::is_valid_hash(&plugin, &authentication_string) {
            Ok(max_user_connections)
        } else {
            Err("Failed to get max user connections".to_owned())
        }
    }

    /// Go `writeInitialHandshake`'s advertised plugin:
    /// `@@global.default_authentication_plugin`.
    pub fn default_authentication_plugin(&self) -> String {
        self.global_vars
            .get("default_authentication_plugin")
            .unwrap_or_else(|_| DEFAULT_AUTH_PLUGIN.to_owned())
    }

    /// Resolves and verifies one native-password response against the LIVE
    /// account table, except that validated skip-grant mode admits the
    /// requested user/peer identity without consulting rows or the response.
    ///
    /// An unknown user or host still executes the native verifier against a
    /// dummy hash before returning [`AuthenticationFailure::AccessDenied`].
    /// An ordinary successful result contains the canonical stored host
    /// pattern; a bypass result deliberately keeps the client-supplied host.
    ///
    /// A passwordless account (empty `authentication_string`) authenticates
    /// only on an empty auth response, which is what a client sends when the
    /// user supplies no password -- except the plugins Go verifies outside
    /// its password arms (`auth_socket`, `tidb_auth_token`, LDAP), which
    /// store an empty string without being passwordless.
    ///
    /// The failed-login lockout and password-expiry checks run in Go's order
    /// (`pkg/session.(*session).Auth`): the auto-lock window is checked and
    /// possibly expired FIRST, before any password comparison, so an account
    /// inside its `PASSWORD_LOCK_TIME` reports 3955 for the right password
    /// too (captured); the `ACCOUNT LOCK` / role check and the password
    /// comparison follow; a wrong password then bumps the failure counter
    /// and may lock the account; a right password clears it; and only a
    /// login that got all the way through is asked whether its password has
    /// expired.
    pub fn authenticate_native(
        &self,
        username: &str,
        remote_host: &str,
        salt: &[u8],
        response: &[u8],
    ) -> Result<AuthenticatedIdentity, AuthenticationFailure> {
        self.authenticate(
            username,
            remote_host,
            salt,
            response,
            TransportKind::PlainTcp,
        )
    }

    /// [`Self::authenticate_native`] told what the connection's transport
    /// actually is, which is what the TLS rules need.
    ///
    /// Go applies them at two different places and this keeps both:
    ///
    /// * `require_secure_transport` (`server/conn.go` line 669) is
    ///   process-wide and fires BEFORE the account is known, so a plaintext
    ///   connection is refused whoever it claims to be. It is read from the
    ///   process atomic, so a `SET GLOBAL` takes effect on the next login.
    /// * the account's own `REQUIRE` clause (`privileges.go`'s `checkSSL`,
    ///   line 795) is per-account and fires INSIDE `ConnectionVerification`,
    ///   after the account is matched and before the password is compared --
    ///   and reports the SAME generic `ErrAccessDenied` a wrong password
    ///   does, so it tells a client nothing about why.
    ///
    /// Skip-grant mode still enforces the process-wide rule first, then skips
    /// the per-account `REQUIRE` rule together with every other account-row
    /// policy because no account row is selected.
    pub fn authenticate(
        &self,
        username: &str,
        remote_host: &str,
        salt: &[u8],
        response: &[u8],
        transport: TransportKind,
    ) -> Result<AuthenticatedIdentity, AuthenticationFailure> {
        let admission = self
            .admit_transport(transport)
            .map_err(|_| AuthenticationFailure::SecureTransportRequired)?;
        self.authenticate_admitted(
            username,
            remote_host,
            salt,
            response,
            tidb_mysql::consts::AuthNativePassword,
            admission,
        )
    }

    /// Applies the process-wide transport gate before any auth-plugin
    /// negotiation and returns a token for the later account verifier.
    pub fn admit_transport(
        &self,
        transport: TransportKind,
    ) -> Result<TransportAdmission, SecureTransportError> {
        let policy = SecureTransportPolicy::new(
            tidb_tls::REQUIRE_SECURE_TRANSPORT.load(std::sync::atomic::Ordering::SeqCst),
        );
        policy.admit(transport)?;
        Ok(TransportAdmission {
            secure_for_account_policy: matches!(
                transport,
                TransportKind::DirectTls | TransportKind::GatewayTls
            ),
            verified_client_certificate: false,
            tls_peer: None,
        })
    }

    /// Verifies the account after [`Self::admit_transport`] succeeded.
    ///
    /// The opaque token prevents the wire owner from accidentally reaching
    /// password/account policy while skipping the earlier process-wide gate.
    ///
    /// `auth_plugin` is the plugin the client authenticated with (Go
    /// `UserIdentity.AuthPlugin`): a `tidb_session_token` login presents a
    /// token another TiDB signed instead of a password.
    pub fn authenticate_admitted(
        &self,
        username: &str,
        remote_host: &str,
        salt: &[u8],
        response: &[u8],
        auth_plugin: &str,
        admission: TransportAdmission,
    ) -> Result<AuthenticatedIdentity, AuthenticationFailure> {
        self.authenticate_with_plugin(
            username,
            remote_host,
            salt,
            response,
            auth_plugin,
            admission,
            None,
            None,
        )
    }

    /// Go `UserPrivileges.ConnectionVerification` / `authenticateWithPlugin`.
    #[allow(clippy::too_many_arguments)]
    pub fn authenticate_with_plugin(
        &self,
        username: &str,
        remote_host: &str,
        salt: &[u8],
        response: &[u8],
        auth_plugin: &str,
        admission: TransportAdmission,
        conn_state: Option<&tidb_variable::vars::TlsConnectionState>,
        auth_conn: Option<&mut dyn tidb_extension::AuthConn>,
    ) -> Result<AuthenticatedIdentity, AuthenticationFailure> {
        let is_tls = admission.secure_for_account_policy;
        let session_token = auth_plugin == tidb_mysql::consts::AuthTiDBSessionToken;
        // Go `session.Auth`: an identity `MatchIdentity` cannot find is
        // access denied before anything else.
        let Some((user, host)) = self.match_identity_account(username, remote_host) else {
            return Err(AuthenticationFailure::AccessDenied);
        };
        if self.skip_with_grant {
            return Ok(AuthenticatedIdentity {
                username: user,
                host,
                in_sandbox_mode: false,
                privilege_bypassed: true,
                internal: false,
                auth_plugin: DEFAULT_AUTH_PLUGIN.to_owned(),
            });
        }
        // Go runs `verifyAccountAutoLock` before `ConnectionVerification`,
        // which is what makes a locked account report 3955 rather than 1045
        // even when the password that arrived was correct -- and what
        // auto-unlocks an account whose `PASSWORD_LOCK_TIME` has run out, so
        // the very next correct password works.
        self.apply_login_policy(&user, &host, tidb_privilege::LoginPolicyAction::Verify)?;
        // Go `pm.ConnectionVerification(user, authUser, authHost, ...)`.
        let (info, verified) = self.privilege_manager().connection_verification(
            tidb_privilege::connection_verification::VerificationRequest {
                username,
                auth_user: &user,
                auth_host: &host,
                response,
                salt,
                session_token,
                is_tls,
                verified_client_certificate: admission.verified_client_certificate,
                tls_peer: admission.tls_peer.as_ref(),
                conn_state,
                default_password_lifetime: self.default_password_lifetime(),
            },
            auth_conn,
        );
        if let Err(error) = verified {
            // Go: "when user enables the account locking function for
            // consecutive login failures, the system updates the login
            // failure count and determines whether to lock the account when
            // authentication fails."
            if info.failed_due_to_wrong_password {
                self.apply_login_policy(&user, &host, tidb_privilege::LoginPolicyAction::Failure)?;
            }
            return Err(error.into());
        }
        let in_sandbox_mode = info.in_sandbox_mode;
        let plugin = self.accounts.plugin(&user, &host).unwrap_or_default();
        self.apply_login_policy(&user, &host, tidb_privilege::LoginPolicyAction::Success)?;
        Ok(AuthenticatedIdentity {
            username: user,
            host,
            in_sandbox_mode,
            privilege_bypassed: false,
            internal: false,
            auth_plugin: if session_token {
                auth_plugin.to_owned()
            } else {
                plugin
            },
        })
    }
}

impl std::fmt::Debug for ConfiguredUserStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConfiguredUserStore")
            .field("account_count", &self.len())
            .finish_non_exhaustive()
    }
}

/// Why a fixture's account text is refused.
#[derive(Debug)]
pub enum ConfiguredUserStoreError {
    /// No account rows were present.
    EmptyStore,
    /// A record does not have four nonempty required fields.
    MalformedRecord {
        /// One-based record line.
        line: usize,
    },
    /// A record selects a plugin outside this milestone.
    UnsupportedPlugin {
        /// One-based record line.
        line: usize,
    },
    /// An exact username/host row occurs more than once.
    DuplicateIdentity {
        /// One-based record line.
        line: usize,
    },
    /// A stored password is neither empty nor a strict native stage-two
    /// hash.
    InvalidPasswordHash {
        /// One-based record line.
        line: usize,
    },
}

impl std::fmt::Display for ConfiguredUserStoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyStore => formatter.write_str("authentication file contains no accounts"),
            Self::MalformedRecord { line } => {
                write!(formatter, "authentication file record {line} is malformed")
            }
            Self::UnsupportedPlugin { line } => write!(
                formatter,
                "authentication file record {line} uses an unsupported plugin"
            ),
            Self::DuplicateIdentity { line } => write!(
                formatter,
                "authentication file record {line} duplicates an identity"
            ),
            Self::InvalidPasswordHash { line } => write!(
                formatter,
                "authentication file record {line} has an invalid password hash"
            ),
        }
    }
}

impl std::error::Error for ConfiguredUserStoreError {}

/// Go `matchIdentity`'s `net.LookupAddr`: the names of a host, none after a
/// lookup that fails.
#[must_use]
pub fn lookup_addr(host: &str) -> Vec<String> {
    match tidb_goruntime::proc::block_on(tidb_goruntime::proc::lookup_addr(host)) {
        Ok(names) => names,
        Err(error) => {
            tidb_log::warn(
                "net.LookupAddr returned an error during auth check",
                &[
                    tidb_log::Field::new("host", tidb_log::Value::Str(host.to_owned())),
                    tidb_log::Field::new("error", tidb_log::Value::Str(format!("lookup {host}: {error}"))),
                ],
            );
            Vec::new()
        }
    }
}

#[cfg(test)]
mod account_tls_batch_admission_controls {
    use tidb_privilege::PrivilegeRegistry;
    use crate::domain::configured_user_store::{AuthenticationFailure, ConfiguredUserStore};
    use crate::domain::secure_transport::TransportKind;
    use tidb_privilege::cluster_privilege_load::LoadedGlobalPriv;

    #[test]
    fn account_tls_batch_authentication_uses_go_canonical_account_host() {
        let registry = PrivilegeRegistry::default();
        registry.load_global_priv(vec![LoadedGlobalPriv {
            user: "root".into(),
            host: "127.%".into(),
            priv_json: r#"{"ssl_type":2}"#.into(),
        }]);
        let users = ConfiguredUserStore::from_accounts(registry);
        // MatchIdentity selected root@%; ConnectionVerification uses that
        // authHost, rather than performing another match against the peer IP.
        assert!(users
            .authenticate("root", "127.0.0.1", &[0; 20], &[], TransportKind::DirectTls)
            .is_ok());
    }

    #[test]
    fn account_tls_batch_require_ssl_does_not_treat_unix_as_tls() {
        let registry = PrivilegeRegistry::default();
        // `mysql.global_priv`'s `REQUIRE SSL` row (Go `SslTypeAny`, 1).
        registry.load_global_priv(vec![tidb_privilege::loaded::LoadedGlobalPriv {
            user: "root".into(),
            host: "%".into(),
            priv_json: r#"{"ssl_type":1}"#.to_owned(),
        }]);
        let users = ConfiguredUserStore::from_accounts(registry);
        assert_eq!(
            users
                .authenticate(
                    "root",
                    "localhost",
                    &[0; 20],
                    &[],
                    TransportKind::UnixSocket
                )
                .unwrap_err(),
            AuthenticationFailure::AccessDenied
        );
    }

    /// Go `matchIdentity`: with `skip_name_resolve` off, an account matches
    /// the name of the client's address too.
    #[test]
    fn an_account_matches_the_name_of_the_address() {
        let registry = tidb_privilege::load::registry_from_user_rows(vec![tidb_privilege::loaded::LoadedUser::new(
            "u",
            "localh%",
            "mysql_native_password",
            "",
        )]);
        let users = ConfiguredUserStore::from_accounts(registry);
        let login = |from: &str| users.authenticate("u", from, &[0; 20], &[], TransportKind::PlainTcp);
        let account = Some(("u".to_owned(), "localh%".to_owned()));
        assert_eq!(users.match_identity_account("u", "127.0.0.1"), account);
        assert_eq!(login("127.0.0.1").unwrap().host(), "localh%");
        assert_eq!(users.match_identity_account("nobody", "127.0.0.1"), None);
        users.global_vars().set("skip_name_resolve", "ON".to_owned()).unwrap();
        assert_eq!(users.match_identity_account("u", "127.0.0.1"), None);
        assert_eq!(login("127.0.0.1").unwrap_err(), AuthenticationFailure::AccessDenied);
        assert_eq!(users.match_identity_account("u", "localhost"), account);
    }
}
