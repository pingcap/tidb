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

//! The password half of account management: `ALTER USER` (Go
//! `executeAlterUser`, MySQL 8.0 dual passwords included), `SET PASSWORD`
//! (Go `executeSetPwd`), and `SHOW CREATE USER` (Go `fetchShowCreateUser`).
//!
//! Split from `crate::account` along Go's own seam -- these three all read
//! and write the SAME per-account credential state (`authentication_string`,
//! `plugin`, the `User_attributes` dual-password/metadata JSON the
//! `crate::user_table` mirror maintains) -- so the account-list statements
//! (`CREATE`/`DROP`/`RENAME USER`, grants, roles) stay in `account.rs` and
//! the credential statements live here.

use tidb_datatype::Datum;

use super::account::{tls_policy_of, PasswordOrLockOptionsInfo, NOT_SPECIFIED};
use super::account_tables::{sql_str, UserInfo};
use crate::DriverError;
use tidb_hack::GoToLower;
use tidb_hack::go_to_lower;

/// The `mysql.user` columns Go `fetchShowCreateUser` reads, in its order.
pub struct ShowCreateUserRow {
    plugin: String,
    account_locked: bool,
    /// `user_attributes->>'$.metadata'`.
    metadata: String,
    token_issuer: String,
    password_reuse_history: Option<String>,
    password_reuse_time: Option<String>,
    password_expired: bool,
    /// `-1` for NULL.
    password_lifetime: i64,
    failed_login_attempts: String,
    password_lock_time_days: String,
    auth_data: String,
    max_user_connections: i64,
}

/// Refuses an authentication plugin the server does not have.
pub(super) fn require_auth_plugin(plugin: &str) -> Result<(), DriverError> {
    if tidb_privilege::is_create_user_plugin(plugin) {
        return Ok(());
    }
    Err(DriverError::from(
        tidb_exeerrors::ERR_PLUGIN_IS_NOT_LOADED.gen_with_stack_by_args(&[plugin.into()]),
    ))
}

/// Go `effectiveAuthPlugin`: the plugin a `mysql.user` row authenticates
/// with; one without a plugin uses the server's default.
fn effective_auth_plugin(plugin: &str, default_plugin: &str) -> String {
    let named = [plugin, default_plugin].into_iter().find(|plugin| !plugin.is_empty());
    named.unwrap_or(tidb_mysql::consts::AuthNativePassword).to_owned()
}

/// Go `dualPasswordOption`: `(retainCurrentPassword, discardOldPassword)`.
pub(super) fn dual_password_option(option: Option<tidb_ast::AlterUserDualPassword>) -> (bool, bool) {
    match option {
        Some(tidb_ast::AlterUserDualPassword::RetainCurrent) => (true, false),
        Some(tidb_ast::AlterUserDualPassword::DiscardOld) => (false, true),
        None => (false, false),
    }
}

/// Go `alterUserHasPrivilegedOptions`: any statement-level option beyond the
/// per-spec password and dual-password clauses.
fn alter_user_has_privileged_options(alter: &tidb_ast::AlterUserStmt) -> bool {
    !alter.tls_options.is_empty()
        || !alter.resource_options.is_empty()
        || !alter.password_options.is_empty()
        || alter.comment_or_attribute.is_some()
        || alter.resource_group.is_some()
}

/// Go `buildAdditionalPasswordEntry`: the `user_attributes` member that keeps
/// the replaced password as the secondary one.
fn build_additional_password_entry(old_pwd: &str, user: &str, host: &str) -> Result<String, DriverError> {
    if old_pwd.is_empty() {
        return Err(DriverError::from(
            tidb_exeerrors::ERR_SECOND_PASSWORD_CANNOT_BE_EMPTY.gen_with_stack_by_args(&[user.to_owned().into(), host.to_owned().into()]),
        ));
    }
    Ok(format!("\"additional_password\": {}", tidb_goruntime::go_json_literal(old_pwd)))
}

fn dual_password_unsupported(plugin: &str) -> DriverError {
    DriverError::from(tidb_terror::MysqlError::unknown(format!(
        "Dual password is not supported for users authenticating with plugin '{plugin}'"
    )))
}

fn current_password_cannot_be_retained(user: &str, host: &str) -> DriverError {
    DriverError::from(
        tidb_exeerrors::ERR_CURRENT_PASSWORD_CANNOT_BE_RETAINED
            .gen_with_stack_by_args(&[user.to_owned().into(), host.to_owned().into()]),
    )
}

/// Go's executor arms, over the session [`super::account_tables::AccountSession`] gives them.
pub trait AccountPasswordExec: super::account::AccountExec {
    /// Go `SimpleExec.checkSandboxMode`: one of the specs gives the session's
    /// own user name (or `CURRENT_USER`) a new password or hash.
    ///
    /// # Errors
    ///
    /// Go `ErrMustChangePassword`.
    fn check_sandbox_mode(&self, specs: &[tidb_ast::CreateUserSpec]) -> Result<(), DriverError> {
        // Go `SessionVars.User.Username`, the claimed name.
        let session_user = self.session_vars().user.as_deref().map(|user| user.username.as_str());
        for spec in specs {
            let has_auth_string = matches!(
                spec.auth,
                Some(tidb_ast::CreateUserAuth::By(_) | tidb_ast::CreateUserAuth::With { credential: Some(_), .. })
            );
            if has_auth_string && (spec.user.current_user || session_user == Some(spec.user.user.as_str()))
            {
                return Ok(());
            }
        }
        Err(DriverError::from(tidb_exeerrors::ERR_MUST_CHANGE_PASSWORD.gen_with_stack_by_args(&[])))
    }

    /// Go `executeAlterUser`.
    fn execute_alter_user(&mut self, alter: &tidb_ast::AlterUserStmt) -> Result<(), DriverError> {
        // Go reads `s.Specs` before `USER()` becomes a spec, so `ALTER USER
        // USER() ...` never leaves the sandbox.
        let disable_sandbox_mode = self.session_vars().sandbox_mode;
        if disable_sandbox_mode {
            self.check_sandbox_mode(&alter.users)?;
        }
        // USER() resolves to the AUTHENTICATED account.
        let synthetic_specs;
        let specs: &[tidb_ast::CreateUserSpec] =
            if alter.user_function_auth.is_some() || alter.user_function_dual_password.is_some() {
                let (user, host) = super::account::own_account(self.current_identity())?;
                synthetic_specs = [tidb_ast::CreateUserSpec {
                    user: tidb_ast::UserSpec { current_user: false, user, host },
                    auth: alter.user_function_auth.clone().map(tidb_ast::CreateUserAuth::By),
                    dual_password: alter.user_function_dual_password,
                }];
                &synthetic_specs
            } else {
                &alter.users
            };
        let max_user_connections = super::account::max_user_connections_option(&alter.resource_options);
        let mut pl_options = PasswordOrLockOptionsInfo::default();
        pl_options.load_options(&alter.password_options)?;
        // Resolve default_authentication_plugin once per statement. An error
        // here is non-fatal: effective_auth_plugin falls back to
        // mysql_native_password when the sysvar is unreadable.
        let default_auth_plugin = self.session_vars().get_global("default_authentication_plugin").unwrap_or_default();
        let effective = |plugin: &str| effective_auth_plugin(plugin, &default_auth_plugin);
        let priv_data = tls_policy_of(&alter.tls_options)?;
        if self.privilege_registry().is_none() {
            return Err(DriverError::unsupported("could not load privilege checker"));
        }
        let has_create_user_priv = self.has_scoped_privilege("", "", tidb_mysql::CreateUserPriv);
        let has_system_user_priv = self.has_dynamic_privilege("SYSTEM_USER", false);
        let has_restricted_user_priv = self.has_dynamic_privilege("RESTRICTED_USER_ADMIN", false);
        let has_system_schema_priv =
            self.has_scoped_privilege(tidb_mysql::consts::SystemDB, tidb_mysql::consts::UserTable, tidb_mysql::UpdatePriv);
        let has_other_stmt_options = alter_user_has_privileged_options(alter);
        let auth_token_options: Vec<&str> = alter
            .tls_options
            .iter()
            .filter_map(|option| match option {
                tidb_ast::AlterUserTlsOption::TokenIssuer(value) => Some(value.as_str()),
                _ => None,
            })
            .collect();
        // Go runs the statement in one internal transaction: a missing account
        // or a failed write is collected and the loop goes on. The statement
        // then fails with every one named (1396), which rolls back what the
        // others changed; under IF EXISTS a missing account is a note.
        let mut failed_users: Vec<String> = Vec::new();
        let mut need_rollback = false;
        let mut users = Vec::with_capacity(specs.len());
        for spec in specs {
            let (retain_current_password, discard_old_password) = dual_password_option(spec.dual_password);
            let dual_pwd_requested = retain_current_password || discard_old_password;
            // Go's `spec.AuthOpt`: the plugin as written, and the new
            // password or hash.
            let (written_plugin, credential) = match &spec.auth {
                None => ("", None),
                Some(tidb_ast::CreateUserAuth::By(password)) => ("", Some(tidb_ast::CreateUserCredential::By(password.clone()))),
                Some(tidb_ast::CreateUserAuth::With { plugin, credential }) => (plugin.as_str(), credential.clone()),
            };
            let (mut user, host) = self.resolve_account(&spec.user)?;
            // Self-classification keys on the AUTHENTICATED identity, of the
            // name as written.
            let alter_current_user = spec.user.current_user || self.is_own_account(&user, &host);
            // alterPassword: a bare self password change (IDENTIFIED BY with
            // no plugin change and no statement-level options), which MySQL
            // allows without CREATE USER.
            let alter_password = spec.auth.is_some() && written_plugin.is_empty() && !has_other_stmt_options;
            // Read the target row BEFORE the privilege gate: classifying an
            // explicit IDENTIFIED WITH as "no plugin change" needs the
            // account's current plugin. A missing user is reported only after
            // the checks, so an unprivileged caller cannot probe for accounts.
            let row = self.user_exists_internal_with_retry_variants(&mut user, &host)?;
            users.push(user.clone());
            let exists = row.is_some();
            let (current_auth_plugin, current_auth_string) = row.unwrap_or_default();
            let same_or_unspecified_plugin =
                written_plugin.is_empty() || effective(written_plugin) == effective(&current_auth_plugin);
            // A dual-password change to the current user's own account that
            // carries no other privileged options and no plugin change is
            // governed by APPLICATION_PASSWORD_ADMIN.
            let self_service_dual_pwd =
                alter_current_user && dual_pwd_requested && !has_other_stmt_options && same_or_unspecified_plugin;
            let need_admin_priv_check = !(alter_current_user && alter_password) && !self_service_dual_pwd;
            let may_alter_users = has_create_user_priv || has_system_schema_priv;
            if need_admin_priv_check && !may_alter_users {
                return Err(DriverError::from(tidb_plannererrors::specific_access_denied("CREATE USER")));
            }
            if self_service_dual_pwd
                && !may_alter_users
                && !self.has_dynamic_privilege("APPLICATION_PASSWORD_ADMIN", false)
            {
                return Err(DriverError::from(tidb_plannererrors::specific_access_denied("APPLICATION_PASSWORD_ADMIN")));
            }
            if !exists {
                failed_users.push(format!("'{user}'@'{host}'"));
                continue;
            }
            if need_admin_priv_check {
                self.require_system_user_privilege_over(&user, &host, (has_system_user_priv, has_restricted_user_priv))?;
                self.require_restricted_user_admin_over(&user, &host, has_restricted_user_priv)?;
            }
            if retain_current_password {
                let resolved_plugin = effective(&current_auth_plugin);
                if !tidb_mysql::is_auth_plugin_clear_text(&resolved_plugin) {
                    return Err(dual_password_unsupported(&resolved_plugin));
                }
                // RETAIN requires a new password to be set, with the same plugin, and the new password must be non-empty.
                let Some(credential) = &credential else {
                    return Err(current_password_cannot_be_retained(&user, &host));
                };
                if !same_or_unspecified_plugin {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_PASSWORD_CANNOT_BE_RETAINED_ON_PLUGIN_CHANGE
                            .gen_with_stack_by_args(&[user.into(), host.into()]),
                    ));
                }
                let (tidb_ast::CreateUserCredential::By(text) | tidb_ast::CreateUserCredential::As(text)) = credential;
                if text.is_empty() {
                    return Err(current_password_cannot_be_retained(&user, &host));
                }
            }
            /// Go `AuthTokenOptionHandler`.
            #[derive(PartialEq)]
            enum AuthTokenOptionHandler {
                /// The final auth plugin is NOT tidb_auth_token.
                NoNeed,
                /// The account already uses tidb_auth_token.
                Optional,
                /// The account becomes a tidb_auth_token one here.
                Require,
            }
            let mut auth_token_option_handler = if current_auth_plugin == tidb_mysql::consts::AuthTiDBAuthToken {
                AuthTokenOptionHandler::Optional
            } else {
                AuthTokenOptionHandler::NoNeed
            };
            // The assignments of the account's UPDATE.
            let mut fields: Vec<String> = Vec::new();
            let mut plugin_changed = false;
            if let Some(auth) = &spec.auth {
                fields.push("password_last_changed=current_timestamp()".to_owned());
                // A bare `IDENTIFIED BY` keeps the account's plugin.
                let auth_plugin = if written_plugin.is_empty() { current_auth_plugin.as_str() } else { written_plugin };
                if auth_plugin == tidb_mysql::consts::AuthTiDBAuthToken {
                    if auth_token_option_handler != AuthTokenOptionHandler::Optional {
                        auth_token_option_handler = AuthTokenOptionHandler::Require;
                    }
                } else {
                    if !auth_plugin.is_empty() {
                        require_auth_plugin(auth_plugin)?;
                    }
                    // Go leaves it for an extension's plugin.
                    if tidb_privilege::extension_auth_plugin(auth_plugin).is_none() {
                        auth_token_option_handler = AuthTokenOptionHandler::NoNeed;
                    }
                }
                plugin_changed = effective(auth_plugin) != effective(&current_auth_plugin);
                // changing the auth method prunes history.
                if plugin_changed {
                    let pruned = self.run_user_table_write(&format!(
                        "DELETE FROM mysql.password_history WHERE Host = {} and User = {};",
                        sql_str(&host),
                        sql_str(&user)
                    ));
                    if pruned.is_err() {
                        failed_users.push(format!("{user}@{host}"));
                        need_rollback = true;
                        break;
                    }
                }
                let auth_string = match &credential {
                    Some(tidb_ast::CreateUserCredential::By(password)) => {
                        if tidb_mysql::is_auth_plugin_clear_text(auth_plugin) {
                            self.validate_password_if_enabled(password)?;
                        }
                        password.as_str()
                    }
                    Some(tidb_ast::CreateUserCredential::As(_)) | None => "",
                };
                // A row without a plugin authenticates with the default one,
                // so its password is encoded for that.
                let resolved_plugin = effective(auth_plugin);
                let (pwd, _) = Self::encode_auth_string(Some(auth), &resolved_plugin)?;
                // for Support Password Reuse Policy.
                // The empty password does not count in the password history and is subject to reuse at any time.
                // https://dev.mysql.com/doc/refman/8.0/en/password-management.html#password-reuse-policy
                if !pwd.is_empty() {
                    let user_detail =
                        UserInfo { host: &host, user: &user, pl_options: &pl_options, pwd: &pwd, auth_string };
                    self.check_password_reuse_policy(&user_detail, &resolved_plugin)?;
                }
                fields.push(format!("authentication_string={}", sql_str(&pwd)));
                // A legacy row without a plugin keeps none.
                if !auth_plugin.is_empty() {
                    fields.push(format!("plugin={}", sql_str(auth_plugin)));
                }
                // From the first account that gets a new password on.
                if credential.is_some() && pl_options.password_expired.is_empty() {
                    pl_options.password_expired = "N";
                }
            }
            if !pl_options.lock_account.is_empty() {
                fields.push(format!("account_locked='{}'", pl_options.lock_account));
            }
            // support alter Password_reuse_history and Password_reuse_time.
            if pl_options.password_history_change {
                fields.push(match pl_options.password_history {
                    NOT_SPECIFIED => "Password_reuse_history = NULL ".to_owned(),
                    value => format!("Password_reuse_history = '{value}' "),
                });
            }
            if pl_options.password_reuse_interval_change {
                fields.push(match pl_options.password_reuse_interval {
                    NOT_SPECIFIED => "Password_reuse_time = NULL ".to_owned(),
                    value => format!("Password_reuse_time = '{value}' "),
                });
            }
            let mut password_locking_info = self.read_password_locking_info(&user, &host, &pl_options)?;
            let password_locking_str =
                super::account_tables::alter_user_failed_login_json(&password_locking_info, pl_options.lock_account);
            if !pl_options.password_expired.is_empty() {
                if user.is_empty() && pl_options.password_expired == "Y" {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_PASSWORD_EXPIRE_ANONYMOUS_USER.gen_with_stack_by_args(&[]),
                    ));
                }
                fields.push(format!("password_expired='{}'", pl_options.password_expired));
            }
            if let Some(lifetime) = pl_options.password_lifetime {
                let lifetime = lifetime.map_or_else(|| "NULL".to_owned(), |days| days.to_string());
                fields.push(format!("password_lifetime={lifetime}"));
            }
            if let Some(count) = max_user_connections {
                // need `CREATE USER` privilege for the operation of modifying max_user_connections.
                if !has_create_user_priv {
                    return Err(DriverError::from(tidb_plannererrors::specific_access_denied("CREATE USER")));
                }
                fields.push(format!("max_user_connections={count}"));
            }
            let mut new_attributes: Vec<String> = Vec::new();
            match &alter.comment_or_attribute {
                Some(tidb_ast::CreateUserCommentOrAttribute::Comment(text)) => {
                    new_attributes.push(format!("\"metadata\": {{\"comment\": \"{text}\"}}"));
                }
                Some(tidb_ast::CreateUserCommentOrAttribute::Attribute(json)) => {
                    new_attributes.push(format!("\"metadata\": {json}"));
                }
                None => {}
            }
            if let Some(name) = &alter.resource_group {
                let is_role = self.is_role_sql(&user, &host)?;
                let name = self.user_resource_group_attribute(name, is_role)?;
                new_attributes.push(format!("\"resource_group\": \"{name}\""));
            }
            let has_password_locking = !password_locking_str.is_empty();
            if has_password_locking {
                new_attributes.push(password_locking_str);
            }
            // RETAIN CURRENT PASSWORD keeps the current authentication_string
            // as the secondary password before this UPDATE overwrites it.
            if retain_current_password {
                new_attributes.push(build_additional_password_entry(&current_auth_string, &user, &host)?);
            }
            // DISCARD OLD PASSWORD removes the secondary password. MySQL also
            // drops it silently when the auth plugin is changed. RETAIN always
            // writes a fresh one, so any pending drop is moot.
            let drop_secondary = (discard_old_password || plugin_changed) && !retain_current_password;
            if new_attributes.len() > 1 || (!new_attributes.is_empty() && !has_password_locking) {
                password_locking_info.contains_no_others = false;
            }
            // Emit a single user_attributes assignment so the merge-then-remove
            // pipeline is expressed in one SQL expression rather than relying on
            // MySQL's left-to-right evaluation of same-row SET assignments.
            let new_attributes_str = sql_str(&format!("{{{}}}", new_attributes.join(",")));
            match (!new_attributes.is_empty(), drop_secondary) {
                (true, true) => fields.push(format!(
                    "user_attributes=json_remove(json_merge_patch(coalesce(user_attributes, '{{}}'), {new_attributes_str}), '$.additional_password')"
                )),
                (true, false) => fields.push(format!(
                    "user_attributes=json_merge_patch(coalesce(user_attributes, '{{}}'), {new_attributes_str})"
                )),
                // NULLIF collapses a now-empty object back to NULL.
                (false, true) => fields.push(
                    "user_attributes=nullif(json_remove(coalesce(user_attributes, '{}'), '$.additional_password'), cast('{}' as json))"
                        .to_owned(),
                ),
                (false, false) => {}
            }
            let warning = match auth_token_option_handler {
                AuthTokenOptionHandler::NoNeed => {
                    (!auth_token_options.is_empty()).then_some("TOKEN_ISSUER is not needed for the auth plugin")
                }
                AuthTokenOptionHandler::Optional | AuthTokenOptionHandler::Require => {
                    fields.extend(auth_token_options.iter().map(|value| format!("token_issuer={}", sql_str(value))));
                    (auth_token_options.is_empty() && auth_token_option_handler == AuthTokenOptionHandler::Require)
                        .then_some("Auth plugin 'tidb_auth_plugin' needs TOKEN_ISSUER")
                }
            };
            if let Some(warning) = warning {
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    warning.to_owned(),
                ));
            }
            if !fields.is_empty() && self.user_table_present() {
                let updated = self.run_user_table_write(&format!(
                    "UPDATE mysql.user SET {} WHERE Host={} and User={};",
                    fields.join(","),
                    sql_str(&host),
                    sql_str(&user),
                ));
                if updated.is_err() {
                    failed_users.push(format!("{user}@{host}"));
                    need_rollback = true;
                    continue;
                }
            }
            // Remove useless Password_locking from User_attributes.
            if self.delete_password_locking_attribute(&user, &host, &password_locking_info).is_err() {
                failed_users.push(format!("{user}@{host}"));
                need_rollback = true;
                continue;
            }
            // Only touch mysql.global_priv when the statement carries a REQUIRE
            // clause that maps to a global_priv value; otherwise ALTER USER would
            // clobber the existing TLS requirements with an empty value.
            if !alter.tls_options.is_empty() && !priv_data.is_empty() {
                let written =
                    self.mirror_global_priv(&user, &host, &priv_data, super::account_tables::GlobalPrivWrite::AlterUser);
                if written.is_err() {
                    failed_users.push(format!("{user}@{host}"));
                    need_rollback = true;
                }
            }
        }
        if !failed_users.is_empty() && (!alter.if_exists || need_rollback) {
            return Err(super::account::cannot_user("ALTER USER", failed_users.join(",")));
        }
        for account in failed_users {
            self.append_sql_warning(tidb_context::SqlWarn::raised(
                tidb_context::WarningLevel::Note,
                tidb_infoschema::infoschema_errors::ERR_USER_DROP_EXISTS.gen_with_stack_by_args(&[account.into()]),
            ));
        }
        self.notify_update_privilege(users)?;
        if disable_sandbox_mode {
            self.session_vars_mut().sandbox_mode = false;
        }
        Ok(())
    }

    /// `SHOW CREATE USER <account>`. Go's `fetchShowCreateUser`
    /// (`pkg/executor/show.go`) reads `mysql.user`/`mysql.global_priv`
    /// columns this tier has no storage for beyond `authentication_string`,
    /// `plugin`, and `account_locked` (the `ACCOUNT LOCK`/`UNLOCK` flag
    /// `set_locked` writes) -- every other clause therefore prints its
    /// Go-observed DEFAULT rather than a tracked value:
    /// - `PASSWORD HISTORY DEFAULT` / `PASSWORD REUSE INTERVAL DEFAULT`
    ///   always (no `Password_reuse_history`/`Password_reuse_time` storage).
    /// - No ` token_issuer`, ` WITH MAX_USER_CONNECTIONS`, or ` ATTRIBUTE`
    ///   suffix (no storage for any of them; Go omits each when its column is
    ///   NULL/empty too, so a freshly created account's line matches byte for
    ///   byte).
    ///
    /// The `PASSWORD EXPIRE ...` clause and the
    /// ` FAILED_LOGIN_ATTEMPTS n PASSWORD_LOCK_TIME n|UNBOUNDED` suffix DO
    /// reflect real stored columns, including the bare `PASSWORD EXPIRE` a
    /// `CREATE ROLE` account prints (Go's `CREATE ROLE` writes
    /// `Password_expired='Y'`) -- the divergence noted here before.
    ///
    /// The `IDENTIFIED WITH '<plugin>' AS '<hash>'` clause DOES reflect the
    /// account's real plugin and stored hash, and `ACCOUNT LOCK`/`UNLOCK`
    /// DOES reflect the real `account_locked` flag (shared with `is_role`;
    /// a `CREATE ROLE` account therefore prints `ACCOUNT LOCK` here, matching
    /// Go).
    fn fetch_show_create_user(
        &mut self,
        spec: &tidb_ast::UserSpec,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (user, host) = self.resolve_account(spec)?;
        // Go `executor/show.go`'s `fetchShowCreateUser` (around line 1873):
        // this statement renders `IDENTIFIED WITH '<plugin>' AS '<hash>'`,
        // so naming an account needs `SELECT` on `mysql.user` -- the
        // privilege that would let the caller read the stored hash directly.
        if !spec.current_user
            && !self.has_scoped_privilege(
                tidb_mysql::consts::SystemDB,
                tidb_mysql::consts::UserTable,
                tidb_mysql::SelectPriv,
            )
        {
            let (caller, caller_host) = super::account::own_account(self.current_identity())?;
            return Err(DriverError::from(tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&["SELECT".into(), caller.into(), caller_host.into(), (tidb_mysql::consts::UserTable.to_owned()).into()])));
        }
        let row = self.show_create_user_row(&user, &host)?;
        let Some(row) = row else {
            return Err(DriverError::from(tidb_exeerrors::ERR_CANNOT_USER.gen_with_stack_by_args(&["SHOW CREATE USER".into(), (format!("'{user}'@'{host}'")).into()])));
        };
        // Go starts from the global `default_authentication_plugin` and takes
        // the row's plugin only when it is non-empty.
        let plugin = if row.plugin.is_empty() {
            self.session_vars()
                .get_global("default_authentication_plugin")
                .map_err(DriverError::from)?
        } else {
            row.plugin
        };
        let account_clause = if row.account_locked { "LOCK" } else { "UNLOCK" };
        let attribute_clause = if row.metadata.is_empty() {
            String::new()
        } else {
            format!(" ATTRIBUTE '{}'", row.metadata)
        };
        let token_issuer = if row.token_issuer.is_empty() {
            String::new()
        } else {
            format!(" token_issuer {}", row.token_issuer)
        };
        let history = row
            .password_reuse_history
            .unwrap_or_else(|| "DEFAULT".to_owned());
        let reuse_interval = row
            .password_reuse_time
            .map_or_else(|| "DEFAULT".to_owned(), |days| format!("{days} DAY"));
        let expire_clause = if row.password_expired {
            "PASSWORD EXPIRE".to_owned()
        } else if row.password_lifetime == 0 {
            "PASSWORD EXPIRE NEVER".to_owned()
        } else if row.password_lifetime > 0 {
            format!("PASSWORD EXPIRE INTERVAL {} DAY", row.password_lifetime)
        } else {
            "PASSWORD EXPIRE DEFAULT".to_owned()
        };
        let failed_login_attempts = if row.failed_login_attempts.is_empty() {
            String::new()
        } else {
            format!(" FAILED_LOGIN_ATTEMPTS {}", row.failed_login_attempts)
        };
        let password_lock_time = match row.password_lock_time_days.as_str() {
            "" => String::new(),
            "-1" => " PASSWORD_LOCK_TIME UNBOUNDED".to_owned(),
            days => format!(" PASSWORD_LOCK_TIME {days}"),
        };
        let max_user_connections = if row.max_user_connections > 0 {
            format!(" WITH MAX_USER_CONNECTIONS {}", row.max_user_connections)
        } else {
            String::new()
        };
        // Go: `authStr` is empty ONLY for `auth_socket` with no stored data;
        // every other plugin (including a native/sha2/sm3 account with an
        // empty, passwordless hash) still prints ` AS '<possibly empty>'`.
        let auth_clause = if plugin == tidb_mysql::consts::AuthSocket && row.auth_data.is_empty() {
            String::new()
        } else {
            format!(" AS '{}'", row.auth_data)
        };
        // Go's `fetchShowCreateUser` reads the `mysql.global_priv` PRIV
        // JSON's `ssl_type` for this clause (captured: `REQUIRE SSL` for an
        // account created with it, `REQUIRE NONE` for one without).
        let require_rows = self.exec_restricted_sql(
            tidb_kv::INTERNAL_TXN_PRIVILEGE,
            &format!(
                "SELECT Priv FROM mysql.global_priv WHERE User={} AND Host={}",
                super::account_tables::sql_str(&user),
                super::account_tables::sql_str(&host)
            ),
        )?;
        let require_clause = match require_rows.as_slice() {
            [row] => tidb_privilege::global_priv_require_str(&row[0].text().unwrap_or_default()),
            _ => "NONE".to_owned(),
        };
        // Go: the account's user and host are escaped as identifiers.
        let sql_mode = self.session_vars().sql_mode();
        let escape = |value: &str| {
            String::from_utf8(tidb_stringutil::escape(value.as_bytes(), sql_mode))
                .expect("quoting UTF-8 preserves UTF-8")
        };
        let account = format!("{}@{}", escape(&user), escape(&host));
        let show_str = format!(
            "CREATE USER {account} IDENTIFIED WITH '{plugin}'{auth_clause} REQUIRE {require_clause}{token_issuer}{max_user_connections} {expire_clause} ACCOUNT {account_clause} PASSWORD HISTORY {history} PASSWORD REUSE INTERVAL {reuse_interval}{failed_login_attempts}{password_lock_time}{attribute_clause}"
        );
        // The column is `buildShowSchema`'s `CREATE USER for <User>`.
        Ok(vec![vec![Datum::Bytes(show_str.into_bytes())]])
    }

    /// Go `fetchShowCreateUser`'s `ExecRestrictedSQL` over `mysql.user`,
    /// column for column; `None` when the account has no row.
    fn show_create_user_row(
        &mut self,
        user: &str,
        host: &str,
    ) -> Result<Option<ShowCreateUserRow>, DriverError> {
        let sql = format!(
            "SELECT plugin, Account_locked, user_attributes->>'$.metadata', Token_issuer, \
             Password_reuse_history, Password_reuse_time, Password_expired, Password_lifetime, \
             user_attributes->>'$.Password_locking.failed_login_attempts', \
             user_attributes->>'$.Password_locking.password_lock_time_days', \
             authentication_string, Max_user_connections \
             FROM mysql.user WHERE User={} AND Host={}",
            super::account_tables::sql_str(user),
            super::account_tables::sql_str(&host.go_to_lower()),
        );
        // Go `fetchShowCreateUser`'s `kv.InternalTxnPrivilege`.
        let rows = self.exec_restricted_sql(tidb_kv::INTERNAL_TXN_PRIVILEGE, &sql)?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        // Go `Row.GetString`: a NULL cell reads as "".
        let text = |index: usize| -> String {
            row.get(index)
                .filter(|value| !value.is_null())
                .and_then(|value| value.to_bytes().ok())
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
                .unwrap_or_default()
        };
        let nullable = |index: usize| row.get(index).is_some_and(|value| !value.is_null());
        Ok(Some(ShowCreateUserRow {
            plugin: text(0),
            account_locked: !text(1).ends_with('N'),
            metadata: text(2),
            token_issuer: text(3),
            password_reuse_history: nullable(4).then(|| text(4)),
            password_reuse_time: nullable(5).then(|| text(5)),
            password_expired: text(6) == "Y",
            password_lifetime: if nullable(7) { row[7].get_int64() } else { -1 },
            failed_login_attempts: text(8),
            password_lock_time_days: text(9),
            auth_data: text(10),
            max_user_connections: row.get(11).map_or(0, Datum::get_int64),
        }))
    }

    /// Go `executeSetPwd`: `SET PASSWORD [FOR <account>] = '<password>'
    /// [RETAIN CURRENT PASSWORD]`, of the session's own account by default.
    fn execute_set_pwd(&mut self, stmt: &tidb_ast::SetPasswordStmt) -> Result<(), DriverError> {
        let named = stmt.user.as_ref().filter(|spec| !spec.current_user);
        let set_pwd_for_self = named.is_none_or(|spec| self.is_own_account(&spec.user, &spec.host));
        let (user, host) = match named {
            Some(spec) if !set_pwd_for_self => {
                // Changing ANOTHER account's password requires TiDB's
                // long-standing cross-user SET PASSWORD authority: SUPER.
                // APPLICATION_PASSWORD_ADMIN covers only self-account
                // secondary passwords, so RETAIN must not relax this check.
                if !self.has_scoped_privilege("", "", tidb_mysql::SuperPriv) {
                    // Go names the client, not the account it matched.
                    let caller = self.session_vars().user.as_deref();
                    let (user, host) =
                        caller.map(|user| (user.username.clone(), user.hostname.clone())).unwrap_or_default();
                    return Err(DriverError::from(
                        tidb_plannererrors::ERR_DBACCESS_DENIED
                            .gen_with_stack_by_args(&[user.into(), host.into(), tidb_mysql::consts::SystemDB.into()]),
                    ));
                }
                (spec.user.clone(), spec.host.clone())
            }
            _ => super::account::own_account(self.current_identity())?,
        };
        // Self-service SET PASSWORD ... RETAIN CURRENT PASSWORD requires
        // APPLICATION_PASSWORD_ADMIN (CREATE USER or the UPDATE privilege on
        // the mysql schema also suffice as a superset).
        if set_pwd_for_self
            && stmt.retain_current_password
            && !(self.has_scoped_privilege("", "", tidb_mysql::CreateUserPriv)
                || self.has_dynamic_privilege("APPLICATION_PASSWORD_ADMIN", false)
                || self.has_scoped_privilege(
                    tidb_mysql::consts::SystemDB,
                    tidb_mysql::consts::UserTable,
                    tidb_mysql::UpdatePriv,
                ))
        {
            return Err(DriverError::from(tidb_plannererrors::specific_access_denied("APPLICATION_PASSWORD_ADMIN")));
        }
        let Some((auth_plugin, current_auth_string)) = self.user_exists_internal(&user, &host)? else {
            return Err(DriverError::from(tidb_exeerrors::ERR_PASSWORD_NO_MATCH.gen_with_stack_by_args(&[])));
        };
        // The resolved plugin drives both the RETAIN check and the encoding
        // below: the privilege cache authenticates a row without a plugin as
        // the default one. The plugin column itself is left untouched.
        let default_auth_plugin = self.session_vars().get_global("default_authentication_plugin").unwrap_or_default();
        let resolved_auth_plugin = effective_auth_plugin(&auth_plugin, &default_auth_plugin);
        if stmt.retain_current_password {
            if !tidb_mysql::is_auth_plugin_clear_text(&resolved_auth_plugin) {
                return Err(dual_password_unsupported(&resolved_auth_plugin));
            }
            if stmt.password.is_empty() {
                return Err(current_password_cannot_be_retained(&user, &host));
            }
        }
        let disable_sandbox_mode = self.session_vars().sandbox_mode;
        if disable_sandbox_mode && !(named.is_none() || self.is_own_account(&user, &go_to_lower(&host))) {
            return Err(DriverError::from(tidb_exeerrors::ERR_MUST_CHANGE_PASSWORD.gen_with_stack_by_args(&[])));
        }
        self.validate_password_if_enabled(&stmt.password)?;
        if resolved_auth_plugin == tidb_mysql::consts::AuthSocket {
            self.append_sql_warning(tidb_context::SqlWarn::raised(
                tidb_context::WarningLevel::Note,
                tidb_exeerrors::ERR_SET_PASSWORD_AUTH_PLUGIN
                    .gen_with_stack_by_args(&[user.as_str().into(), host.as_str().into()]),
            ));
        }
        let pwd = tidb_privilege::encode_password_for_plugin(
            &resolved_auth_plugin,
            &tidb_privilege::PluginCredential::By(&stmt.password),
        )?;
        // for Support Password Reuse Policy.
        // The empty password does not count in the password history and is subject to reuse at any time.
        // https://dev.mysql.com/doc/refman/8.0/en/password-management.html#password-reuse-policy
        if !pwd.is_empty() {
            let user_detail = UserInfo {
                host: &host,
                user: &user,
                pl_options: &PasswordOrLockOptionsInfo::default(),
                pwd: &pwd,
                auth_string: &stmt.password,
            };
            self.check_password_reuse_policy(&user_detail, &resolved_auth_plugin)?;
        }
        // update mysql.user; RETAIN CURRENT PASSWORD promotes the current
        // authentication_string to user_attributes.$.additional_password.
        let attributes = if stmt.retain_current_password {
            let entry = build_additional_password_entry(&current_auth_string, &user, &host)?;
            format!(
                ",user_attributes=json_merge_patch(coalesce(user_attributes, '{{}}'), {})",
                sql_str(&format!("{{{entry}}}"))
            )
        } else {
            String::new()
        };
        if self.user_table_present() {
            self.run_user_table_write(&format!(
                "UPDATE mysql.user SET authentication_string={},password_expired='N',\
                 password_last_changed=current_timestamp(){attributes} WHERE User={} AND Host={};",
                sql_str(&pwd),
                sql_str(&user),
                sql_str(&go_to_lower(&host)),
            ))?;
        }
        self.notify_update_privilege(vec![user])?;
        if disable_sandbox_mode {
            self.session_vars_mut().sandbox_mode = false;
        }
        Ok(())
    }
}

impl<S: super::account_tables::AccountSession > AccountPasswordExec for S {}
