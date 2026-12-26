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

//! Account management: `CREATE`/`DROP`/`ALTER`/`RENAME USER`, `SET PASSWORD`,
//! and `GRANT`/`REVOKE`/`SHOW GRANTS`.
//!
//! These are the arms `Session::dispatch_admin_stmt` delegates to; grouped together because they
//! all read and write the same `mysql.user` / privilege-registry state the
//! `privilege` module models.

use std::sync::Arc;

use crate::simple::account_tables::sql_str;

use tidb_datatype::Datum;
use tidb_variable::{SessionVars, VarError};

use crate::DriverError;
use tidb_privilege::PrivilegeTypeExt;
use tidb_hack::GoCaseCompare;
use tidb_password_validation::{self as password_validation, GlobalVarAccessor, PasswordUser, PwdError};
use tidb_expr::ToTerror;

struct SessionPasswordGlobals<'a>(&'a SessionVars);

impl GlobalVarAccessor for SessionPasswordGlobals<'_> {
    type Error = VarError;

    fn get_global_sys_var(&self, name: &str) -> Result<String, Self::Error> {
        self.0.get_global(name)
    }
}

fn password_validation_error(error: PwdError<VarError>) -> DriverError {
    match error {
        PwdError::Accessor(error) => DriverError::from(error),
        PwdError::ParseInt(error) => DriverError::Exec(crate::ExecError::internal(format!(
            "invalid validate_password numeric setting: {error}"
        ))),
        PwdError::NotValid(reason) => DriverError::from(
            tidb_variable::variable_errors::ERR_NOT_VALID_PASSWORD
                .gen_with_stack_by_args(&[reason.into()]),
        ),
    }
}

/// Which non-global `GRANT`/`REVOKE` scope a privilege list is being
/// validated against -- selects between Go's `mysql.AllDBPrivs` and
/// `mysql.AllTablePrivs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeKind {
    /// `ON db.*`.
    Database,
    /// `ON db.t`.
    Table,
}

/// Go master `materializedViewTablePrivs`.
const MATERIALIZED_VIEW_TABLE_PRIVS: [tidb_mysql::PrivilegeType; 5] = [
    tidb_mysql::SelectPriv,
    tidb_mysql::ShowViewPriv,
    tidb_mysql::AlterPriv,
    tidb_mysql::DropPriv,
    tidb_mysql::OperateViewPriv,
];

/// Go master `tablePrivsForGrantTarget`: the table and column privileges
/// `GRANT ALL` stores for the target.
fn table_privs_for_grant_target(
    target: Option<&tidb_model::TableInfo>,
) -> (Vec<tidb_mysql::PrivilegeType>, Vec<tidb_mysql::PrivilegeType>) {
    match target {
        Some(info) if info.materialized_view.is_some() || info.materialized_view_log.is_some() => {
            (MATERIALIZED_VIEW_TABLE_PRIVS.to_vec(), Vec::new())
        }
        Some(info) if info.materialized_view_shadow.is_some() => (Vec::new(), Vec::new()),
        _ => (tidb_mysql::ALL_TABLE_PRIVS.to_vec(), tidb_mysql::ALL_COLUMN_PRIVS.to_vec()),
    }
}

/// Go master `validateGrantOnSpecialMViewObject`: a materialized view or its
/// log takes only the privileges that cannot write it, and a shadow table
/// none.
fn validate_grant_on_special_mview_object(
    info: &tidb_model::TableInfo,
    privileges: &[tidb_ast::GrantPrivilege],
) -> Result<(), DriverError> {
    if info.materialized_view.is_none() && info.materialized_view_log.is_none() && info.materialized_view_shadow.is_none() {
        return Ok(());
    }
    let name = info.name.original();
    if info.materialized_view_shadow.is_some() {
        return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
            "cannot grant privileges on materialized view shadow table {name}"
        ))));
    }
    let object_type = if info.materialized_view_log.is_some() { "materialized view log" } else { "materialized view" };
    for privilege in privileges {
        let Some(priv_) = tidb_mysql::privilege_from_grant_name(&privilege.name) else {
            continue;
        };
        if !privilege.columns.is_empty() && priv_ != tidb_mysql::SelectPriv && priv_ != tidb_mysql::UsagePriv {
            return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
                "cannot grant {priv_} column privilege on {object_type} {name}"
            ))));
        }
        // Go `isSafeMViewObjectGrantPriv`.
        let safe = matches!(priv_, tidb_mysql::AllPriv | tidb_mysql::UsagePriv | tidb_mysql::GrantPriv)
            || MATERIALIZED_VIEW_TABLE_PRIVS.contains(&priv_);
        if privilege.columns.is_empty() && !safe {
            return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
                "cannot grant {priv_} privilege on {object_type} {name}"
            ))));
        }
    }
    Ok(())
}

/// A TABLE-scope `GRANT`/`REVOKE` privilege list split into the two kinds of
/// row it writes: the `mysql.Tables_priv` privileges (those written without a
/// column list) and the `mysql.Columns_priv` ones. One statement may carry
/// both (captured: `GRANT SELECT, INSERT (a), UPDATE ON cg.t` writes a table
/// row of `SELECT,UPDATE` and a column row of `INSERT` on `a`, and
/// `SHOW GRANTS` prints them as two lines).
#[derive(Debug, Default)]
pub struct TableScopePrivs {
    /// The privileges written without a column list.
    table: Vec<tidb_mysql::PrivilegeType>,
    /// `(column, mask)` in the order the columns were first named, merged so
    /// that a column named by several privileges appears once.
    columns: Vec<(String, u64)>,
}

/// Go's `passwordOrLockOptionsInfo` after `loadOptions`: the account-state
/// changes ONE `CREATE`/`ALTER USER` statement's `PASSWORD ...` /
/// `ACCOUNT ...` / `FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME` clauses
/// add up to. Every field is `None` when the statement wrote no clause of
/// that kind, which is the distinction `ALTER USER` needs: an unwritten
/// option keeps the account's current value rather than resetting it.
#[derive(Default)]
pub struct PasswordOrLockOptions {
    /// `ACCOUNT LOCK` / `ACCOUNT UNLOCK`.
    pub(crate) locked: Option<bool>,
    /// `FAILED_LOGIN_ATTEMPTS n`, clamped as Go clamps it.
    pub(crate) failed_login_attempts: Option<i64>,
    /// `PASSWORD_LOCK_TIME n | UNBOUNDED`; `UNBOUNDED` is `-1`.
    pub(crate) password_lock_time_days: Option<i64>,
    /// `PASSWORD EXPIRE [DEFAULT | NEVER | INTERVAL n DAY]`.
    pub(crate) expire: Option<tidb_privilege::PasswordExpireSetting>,
    /// Outer None means omitted; inner None means DEFAULT.
    pub(crate) history: Option<Option<i64>>,
    pub(crate) reuse_days: Option<Option<i64>>,
}

/// Go clamps `FAILED_LOGIN_ATTEMPTS` and `PASSWORD_LOCK_TIME` to
/// `math.MaxInt16` rather than rejecting a larger count.
const MAX_PASSWORD_LOCK_COUNT: i64 = i16::MAX as i64;

/// Go rejects `PASSWORD EXPIRE INTERVAL n DAY` outside `1 ..= MaxUint16`
/// with `ErrWrongValue2("DAY", n)`.
const MAX_PASSWORD_EXPIRE_INTERVAL_DAYS: i64 = u16::MAX as i64;

impl PasswordOrLockOptions {
    /// Go's `passwordOrLockOptionsInfo.loadOptions`.
    ///
    /// Go reads the expiry clauses BACKWARD (stopping at the first one it
    /// finds) and every other clause forward, overwriting as it goes -- two
    /// directions, one rule: the LAST clause of each kind wins. A single
    /// forward pass that overwrites therefore reproduces both, with no
    /// direction to special-case (captured:
    /// `FAILED_LOGIN_ATTEMPTS 1 PASSWORD_LOCK_TIME unbounded
    /// FAILED_LOGIN_ATTEMPTS 5 PASSWORD_LOCK_TIME 5` stores 5 and 5).
    pub(crate) fn load(
        options: &[tidb_ast::CreateUserPasswordOption],
    ) -> Result<Self, DriverError> {
        use tidb_ast::AlterUserPasswordExpire as Expire;
        use tidb_ast::CreateUserPasswordOption as Option_;
        let mut loaded = Self::default();
        for option in options {
            match option {
                Option_::AccountLock => loaded.locked = Some(true),
                Option_::AccountUnlock => loaded.locked = Some(false),
                Option_::FailedLoginAttempts(count) => {
                    loaded.failed_login_attempts = Some((*count).min(MAX_PASSWORD_LOCK_COUNT));
                }
                Option_::PasswordLockTime(days) => {
                    loaded.password_lock_time_days = Some((*days).min(MAX_PASSWORD_LOCK_COUNT));
                }
                Option_::PasswordLockTimeUnbounded => loaded.password_lock_time_days = Some(-1),
                Option_::Expire(Expire::Expire) => {
                    loaded.expire = Some(tidb_privilege::PasswordExpireSetting::Now);
                }
                Option_::Expire(Expire::Default) => {
                    loaded.expire = Some(tidb_privilege::PasswordExpireSetting::Default);
                }
                Option_::Expire(Expire::Never) => {
                    loaded.expire = Some(tidb_privilege::PasswordExpireSetting::Never);
                }
                Option_::Expire(Expire::Interval(days)) => {
                    if *days <= 0 || *days > MAX_PASSWORD_EXPIRE_INTERVAL_DAYS {
                        return Err(DriverError::from(
                            tidb_datatype::types_errors::ERR_WRONG_VALUE2
                                .gen_with_stack_by_args(&[
                                    "DAY".into(),
                                    (*days).to_string().into(),
                                ]),
                        ));
                    }
                    loaded.expire = Some(tidb_privilege::PasswordExpireSetting::Interval(*days));
                }
                Option_::History(count) => {
                    loaded.history = Some(Some((*count).min(u16::MAX as i64)))
                }
                Option_::HistoryDefault => loaded.history = Some(None),
                Option_::ReuseInterval(days) => {
                    loaded.reuse_days = Some(Some((*days).min(u16::MAX as i64)))
                }
                Option_::ReuseDefault => loaded.reuse_days = Some(None),
                // This grammar exposes only DEFAULT, which is the source default.
                Option_::RequireCurrentDefault => {}
            }
        }
        Ok(loaded)
    }

}

/// Go `notSpecified`.
const NOT_SPECIFIED: i64 = -1;

/// Go `passwordOrLockOptionsInfo` after `loadOptions`, with CREATE USER's
/// starting values.
#[allow(missing_docs)]
pub struct PasswordOrLockOptionsInfo {
    pub(crate) lock_account: &'static str,
    pub(crate) password_expired: &'static str,
    pub(crate) password_lifetime: Option<i64>,
    pub(crate) password_history: i64,
    pub(crate) password_history_change: bool,
    pub(crate) password_reuse_interval: i64,
    pub(crate) password_reuse_interval_change: bool,
    pub(crate) failed_login_attempts: i64,
    pub(crate) failed_login_attempts_change: bool,
    pub(crate) password_lock_time: i64,
    pub(crate) password_lock_time_change: bool,
}

impl PasswordOrLockOptions {
    /// Go `executeCreateUser`'s `plOptions` after `loadOptions`.
    pub(crate) fn create_user_info(&self) -> PasswordOrLockOptionsInfo {
        let (password_expired, password_lifetime) = match self.expire {
            Some(tidb_privilege::PasswordExpireSetting::Now) => ("Y", None),
            Some(tidb_privilege::PasswordExpireSetting::Never) => ("N", Some(0)),
            Some(tidb_privilege::PasswordExpireSetting::Interval(days)) => ("N", Some(days)),
            Some(tidb_privilege::PasswordExpireSetting::Default) | None => ("N", None),
        };
        PasswordOrLockOptionsInfo {
            lock_account: if self.locked == Some(true) { "Y" } else { "N" },
            password_expired,
            password_lifetime,
            password_history: self.history.flatten().unwrap_or(NOT_SPECIFIED),
            password_history_change: self.history.is_some(),
            password_reuse_interval: self.reuse_days.flatten().unwrap_or(NOT_SPECIFIED),
            password_reuse_interval_change: self.reuse_days.is_some(),
            failed_login_attempts: self.failed_login_attempts.unwrap_or(0),
            failed_login_attempts_change: self.failed_login_attempts.is_some(),
            password_lock_time: self.password_lock_time_days.unwrap_or(0),
            password_lock_time_change: self.password_lock_time_days.is_some(),
        }
    }
}

/// Go `createUserFailedLoginJSON`.
fn create_user_failed_login_json(info: &PasswordOrLockOptionsInfo) -> String {
    // Record only when either failedLoginAttempts and passwordLockTime is not 0
    if (info.failed_login_attempts_change && info.failed_login_attempts != 0)
        || (info.password_lock_time_change && info.password_lock_time != 0)
    {
        return format!(
            "\"Password_locking\": {{\"failed_login_attempts\": {},\"password_lock_time_days\": {}}}",
            info.failed_login_attempts, info.password_lock_time
        );
    }
    String::new()
}

/// The account identity a written role names. Go's role grammar defaults the
/// omitted host to `%`, the same wildcard host `CREATE USER r` gets, which is
/// what makes `CREATE ROLE r` and `CREATE USER r` collide.
fn role_identity(spec: &tidb_ast::RoleIdentity) -> tidb_privilege::Account {
    let host = if spec.host.is_empty() {
        "%".to_owned()
    } else {
        spec.host.clone()
    };
    (spec.role.clone(), host)
}

#[test]
fn duplicate_require_precedes_value_validation() {
    use tidb_ast::AlterUserTlsOption as T;

    let issuer = T::Issuer("CN=TiDB,OU=PingCAP".into());
    let other = T::Issuer("CN=TiDB,OU=PingCAP2".into());
    let error = tls_policy_of(&[issuer.clone(), other]).unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(error.message, "Duplicate require ISSUER clause");
    let error = tls_policy_of(&[issuer]).unwrap_err().to_mysql_error();
    assert_eq!(error.message, "invalid X509_NAME input: CN=TiDB,OU=PingCAP");

    let error = tls_policy_of(&[
        T::Cipher("invalid".into()),
        T::Subject("/CN=a".into()),
        T::Subject("/CN=b".into()),
    ])
    .unwrap_err();
    assert_eq!(error.to_string(), "Duplicate require SUBJECT clause");
}

/// Go executor/grant.go's tlsOption2GlobalPriv: reject duplicate or invalid
/// clauses before publishing the complete REQUIRE image. An omitted clause
/// produces the empty NONE policy (`{}`), a TOKEN_ISSUER-only one no policy at
/// all (empty, Go's nil); specified properties retain their text.
pub fn tls_policy_of(
    options: &[tidb_ast::AlterUserTlsOption],
) -> Result<String, DriverError> {
    use tidb_ast::AlterUserTlsOption as T;
    let invalid = |message: String| DriverError::Exec(crate::ExecError::internal(message));
    // Go checks the whole REQUIRE list for duplicates before validating any value.
    let mut seen = std::collections::HashSet::new();
    for option in options {
        if !seen.insert(std::mem::discriminant(option)) {
            let kind = match option {
                T::Cipher(_) => "CIPHER",
                T::Issuer(_) => "ISSUER",
                T::Subject(_) => "SUBJECT",
                T::San(_) => "SAN",
                _ => "",
            };
            return Err(invalid(format!("Duplicate require {kind} clause")));
        }
    }
    let mut fields = serde_json::Map::new();
    for option in options {
        let (policy, key, value) = match option {
            T::None => (0, None, None),
            T::Ssl => (1, None, None),
            T::X509 => (2, None, None),
            T::Cipher(v) => (3, Some("ssl_cipher"), Some(v)),
            T::Issuer(v) => (3, Some("x509_issuer"), Some(v)),
            T::Subject(v) => (3, Some("x509_subject"), Some(v)),
            T::San(v) => (3, Some("san"), Some(v)),
            // Go `case ast.TokenIssuer:` sets no TLS property.
            T::TokenIssuer(_) => continue,
        };
        if policy == 0 {
            fields.remove("ssl_type");
        } else {
            fields.insert("ssl_type".into(), policy.into());
        }
        if let (Some(key), Some(value)) = (key, value) {
            match option {
                T::Cipher(_)
                    if !value.is_empty()
                        && !tidb_tls::SUPPORT_CIPHER.contains(value.as_str()) =>
                {
                    return Err(invalid(format!("Unsupported cipher suite: {value}")))
                }
                T::Issuer(_) | T::Subject(_) => {
                    tidb_privilege::check_support_x509_name_oneline(value).map_err(invalid)?;
                }
                T::San(_) => {
                    tidb_privilege::parse_and_check_san(value).map_err(invalid)?;
                }

                _ => {}
            }
            if !value.is_empty() {
                fields.insert(key.into(), value.clone().into());
            }
        }
    }
    // Priv is LONGTEXT, so Go's struct field order and encoding/json string
    // escaping are observable through SELECT Priv as well as reload.
    #[derive(serde::Serialize)]
    struct OrderedPolicy<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        ssl_type: Option<&'a serde_json::Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ssl_cipher: Option<&'a serde_json::Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        x509_issuer: Option<&'a serde_json::Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        x509_subject: Option<&'a serde_json::Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        san: Option<&'a serde_json::Value>,
    }
    // Go `tlsOption2GlobalPriv` answers nil (no `global_priv` value) when
    // options were given but none sets an SSL type: TOKEN_ISSUER only.
    if !options.is_empty() && options.iter().all(|option| matches!(option, T::TokenIssuer(_))) {
        return Ok(String::new());
    }
    let policy = OrderedPolicy {
        ssl_type: fields.get("ssl_type"),
        ssl_cipher: fields.get("ssl_cipher"),
        x509_issuer: fields.get("x509_issuer"),
        x509_subject: fields.get("x509_subject"),
        san: fields.get("san"),
    };
    let policy = serde_json::to_string(&policy).map_err(|error| invalid(error.to_string()))?;
    Ok(tidb_stringutil::go_json_html_escape(&policy))
}


/// Go `resourceOptionsInfo.loadResourceOptions`' MAX_USER_CONNECTIONS: the
/// last one written, capped at `math.MaxInt16`; `None` when absent.
pub fn max_user_connections_option(
    options: &[tidb_ast::AlterUserResourceOption],
) -> Option<i64> {
    options
        .iter()
        .rev()
        .find(|option| option.kind == tidb_ast::AlterUserResourceKind::MaxUserConnections)
        .map(|option| option.count.min(i64::from(i16::MAX)))
}

/// Go folds the ATTRIBUTE text into `{"metadata": <text>}` and stores the whole
/// document in the `User_attributes` JSON column, so a malformed text is that
/// column's `Invalid JSON text` (3140).
pub fn invalid_user_attribute_json() -> DriverError {
    DriverError::Mysql(crate::MysqlError::from_terror(
        &tidb_exprctx::JsonError::InvalidText.to_terror(),
    ))
}

/// Go `containsNonDynamicPriv`.
fn contains_non_dynamic_priv(privileges: &[tidb_ast::GrantPrivilege]) -> bool {
    privileges.iter().any(|privilege| !privilege.dynamic)
}

/// Go's executor arms, over the session [`super::account_tables::AccountSession`] gives them.
pub trait AccountExec: super::account_tables::UserTableExec {


    /// Go `pwdValidator.ValidatePassword` when `validate_password.enable`
    /// is on; a no-op otherwise.
    fn validate_password_if_enabled(&self, password: &str) -> Result<(), DriverError> {
        let globals = SessionPasswordGlobals(self.session_vars());
        let enabled = globals
            .get_global_sys_var("validate_password.enable")
            .is_ok_and(|value| value.eq_ignore_ascii_case("ON") || value == "1");
        if !enabled {
            return Ok(());
        }
        let user = self.session_vars().user.as_deref().map(|user| PasswordUser {
            auth_username: user.auth_username.as_str().into(),
            username: user.username.as_str().into(),
        });
        let password = tidb_goruntime::GoString::from(password);
        password_validation::validate_password(&password, user.as_ref(), &globals)
            .map_err(password_validation_error)
    }

    /// `CREATE USER [IF NOT EXISTS] <account> [IDENTIFIED BY '<password>']`.
    /// Go `simple.go`'s `executeCreateUser`, minus resource limits and
    /// account annotations, which this tier has no storage for and therefore
    /// refuses rather than silently drops.
    ///
    /// `IDENTIFIED BY` stores the account's
    /// `mysql.user.authentication_string` (see
    /// [`tidb_privilege::encode_password`]), which is the same row the wire front
    /// end verifies a login against -- so an account created here can
    /// immediately log in with that password.
    /// Go's `executeCreateUser` gate (`executor/simple.go` around line 1051):
    /// `INSERT` on `mysql.user`, else the global `CREATE USER` privilege.
    ///
    /// The role form accepts `CreateRolePriv` as well (`simple.go` line
    /// 1060), and it is a real `mysql.user` column (`Create_role_priv`), so
    /// it is a privilege here like any other. Measured: an account holding
    /// only `GRANT CREATE ROLE ON *.*` creates a ROLE and is refused
    /// `CREATE USER` with `CREATE User`.
    ///
    /// The privilege text is Go's own argument VERBATIM, capitalization
    /// quirk included: `CREATE USER` reports `CREATE User`.
    fn require_create_user_privilege(&self, is_role: bool) -> Result<(), DriverError> {
        if self.has_scoped_privilege(
            tidb_mysql::consts::SystemDB,
            tidb_mysql::consts::UserTable,
            tidb_mysql::InsertPriv,
        ) || self.has_scoped_privilege("", "", tidb_mysql::CreateUserPriv)
            || (is_role && self.has_scoped_privilege("", "", tidb_mysql::CreateRolePriv))
        {
            return Ok(());
        }
        Err(DriverError::from(
            tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED.gen_with_stack_by_args(&[
                (if is_role {
                    "CREATE ROLE or CREATE USER"
                } else {
                    "CREATE User"
                }
                .to_owned())
                .into(),
            ]),
        ))
    }

    /// Go's `executeDropUser` gate (`executor/simple.go` around line 2519):
    /// `DELETE` on `mysql.user`, else the global `CREATE USER` privilege, and
    /// for the role form `DROP ROLE` as well (measured: an account holding
    /// only `GRANT DROP ROLE ON *.*` drops a role and is refused
    /// `DROP USER`).
    fn require_drop_user_privilege(&self, is_role: bool) -> Result<(), DriverError> {
        if self.has_scoped_privilege(
            tidb_mysql::consts::SystemDB,
            tidb_mysql::consts::UserTable,
            tidb_mysql::DeletePriv,
        ) || self.has_scoped_privilege("", "", tidb_mysql::CreateUserPriv)
            || (is_role && self.has_scoped_privilege("", "", tidb_mysql::DropRolePriv))
        {
            return Ok(());
        }
        Err(DriverError::from(
            tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED.gen_with_stack_by_args(&[
                (if is_role {
                    "DROP ROLE or CREATE USER"
                } else {
                    "CREATE USER"
                }
                .to_owned())
                .into(),
            ]),
        ))
    }

    /// Go's shared `SYSTEM_USER` guard on `DROP USER`/`ALTER USER`
    /// (`executor/simple.go` around lines 2563 and 1958): an account that
    /// itself holds `SYSTEM_USER` may only be modified by a caller who holds
    /// `SYSTEM_USER` (or `RESTRICTED_USER_ADMIN`) too. Because SUPER is the
    /// fallback for every dynamic privilege, this reads as "only a SUPER may
    /// touch a SUPER", which is why Go's message names both.
    fn require_system_user_privilege_over(
        &self,
        user: &str,
        host: &str,
        privileges: (bool, bool),
    ) -> Result<(), DriverError> {
        if self.enforces_account_privileges()
            && !(privileges.0 || privileges.1)
            && self.target_has_dynamic_privilege(user, host, "SYSTEM_USER") {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["SYSTEM_USER or SUPER".into()]),
            ));
        }
        Ok(())
    }

    /// Go `executeAlterUser`'s extension of that guard under SEM: SUPER does
    /// not stand in for `RESTRICTED_USER_ADMIN`, so an account that holds it
    /// is altered only by a caller that holds it too. `DROP USER` checks this
    /// with the statement's visits.
    fn require_restricted_user_admin_over(&self, user: &str, host: &str, held: bool) -> Result<(), DriverError> {
        if self.enforces_account_privileges()
            && !held
            && tidb_sem_compat::is_enabled()
            && self.target_has_dynamic_privilege(user, host, "RESTRICTED_USER_ADMIN")
        {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["RESTRICTED_USER_ADMIN".into()]),
            ));
        }
        Ok(())
    }

    /// Whether this session's account statements are checked: it logged in,
    /// against accounts, without the skip-grant bypass.
    fn enforces_account_privileges(&self) -> bool {
        !self.privilege_checks_bypassed() && self.privilege_registry().is_some() && self.current_identity().is_some()
    }

    /// Whether `(user, host)` is the account this session authenticated as --
    /// Go's `alterCurrentUser`, which keys on the AUTHENTICATED identity so a
    /// statement naming that account explicitly is still self-service.
    fn is_own_account(&self, user: &str, host: &str) -> bool {
        self.current_identity() == Some((user, host))
    }

    /// `CREATE USER`: Go `executeCreateUser`.
    #[allow(clippy::too_many_arguments)]
    fn create_user_stmt(
        &mut self,
        if_not_exists: bool,
        users: &[tidb_ast::CreateUserSpec],
        tls_options: &[tidb_ast::AlterUserTlsOption],
        resource_options: &[tidb_ast::AlterUserResourceOption],
        password_options: &[tidb_ast::CreateUserPasswordOption],
        comment_or_attribute: &Option<tidb_ast::CreateUserCommentOrAttribute>,
        resource_group: &Option<String>,
    ) -> Result<(), DriverError> {
        let specs: Vec<(&str, &str, Option<&tidb_ast::CreateUserAuth>, bool)> = users
            .iter()
            .map(|spec| (spec.user.user.as_str(), spec.user.host.as_str(), spec.auth.as_ref(), spec.dual_password.is_some()))
            .collect();
        self.execute_create_user(
            false,
            if_not_exists,
            &specs,
            tls_options,
            resource_options,
            password_options,
            comment_or_attribute,
            resource_group,
        )
    }

    /// `CREATE ROLE`: Go `executeCreateUser` with `IsCreateRole`; a role's
    /// omitted host is `%`.
    fn create_role_stmt(
        &mut self,
        if_not_exists: bool,
        roles: &[tidb_ast::RoleIdentity],
    ) -> Result<(), DriverError> {
        let identities: Vec<(String, String)> = roles.iter().map(role_identity).collect();
        let specs: Vec<(&str, &str, Option<&tidb_ast::CreateUserAuth>, bool)> = identities
            .iter()
            .map(|(user, host)| (user.as_str(), host.as_str(), None, false))
            .collect();
        self.execute_create_user(true, if_not_exists, &specs, &[], &[], &[], &None, &None)
    }

    /// Go `executeCreateUser`: every account validated while ONE `INSERT
    /// INTO mysql.user` is composed, then that INSERT, the password history
    /// and the `mysql.global_priv` rows, on the statement's system session.
    #[allow(clippy::too_many_arguments)]
    fn execute_create_user(
        &mut self,
        is_create_role: bool,
        if_not_exists: bool,
        specs: &[(&str, &str, Option<&tidb_ast::CreateUserAuth>, bool)],
        tls_options: &[tidb_ast::AlterUserTlsOption],
        resource_options: &[tidb_ast::AlterUserResourceOption],
        password_options: &[tidb_ast::CreateUserPasswordOption],
        comment_or_attribute: &Option<tidb_ast::CreateUserCommentOrAttribute>,
        resource_group: &Option<String>,
    ) -> Result<(), DriverError> {
        // Check `CREATE USER` privilege.
        self.require_create_user_privilege(is_create_role)?;
        let priv_data = tls_policy_of(tls_options)?;
        let token_issuer = tls_options
            .iter()
            .rev()
            .find_map(|option| match option {
                tidb_ast::AlterUserTlsOption::TokenIssuer(value) => Some(value.as_str()),
                _ => None,
            })
            .unwrap_or_default();
        // Go `loadResourceOptions`.
        let max_user_connections = max_user_connections_option(resource_options).unwrap_or(0);
        let mut pl_options = PasswordOrLockOptions::load(password_options)?.create_user_info();
        // MySQL rejects RETAIN CURRENT PASSWORD / DISCARD OLD PASSWORD in
        // CREATE USER; a new user always starts with a single primary password.
        if specs.iter().any(|(_, _, _, dual)| *dual) {
            return Err(DriverError::unsupported(
                "RETAIN CURRENT PASSWORD / DISCARD OLD PASSWORD clause is not supported in CREATE USER statement",
            ));
        }
        let password_locking = create_user_failed_login_json(&pl_options);
        if is_create_role {
            pl_options.lock_account = "Y";
            pl_options.password_expired = "Y";
        }
        let mut user_attributes = Vec::new();
        match comment_or_attribute {
            Some(tidb_ast::CreateUserCommentOrAttribute::Comment(text)) => {
                user_attributes.push(format!("\"metadata\": {{\"comment\": \"{text}\"}}"));
            }
            Some(tidb_ast::CreateUserCommentOrAttribute::Attribute(json)) => {
                user_attributes.push(format!("\"metadata\": {json}"));
            }
            None => {}
        }
        if let Some(name) = resource_group {
            let name = self.user_resource_group_attribute(name, is_create_role)?;
            user_attributes.push(format!("\"resource_group\": \"{name}\""));
        }
        // If FAILED_LOGIN_ATTEMPTS and PASSWORD_LOCK_TIME are both specified to 0, a string of 0 length is generated.
        if !password_locking.is_empty() {
            user_attributes.push(password_locking);
        }
        let user_attributes_str = format!("{{{}}}", user_attributes.join(","));
        let save_passwd_history = self.whether_save_password_history(&pl_options)?;
        let default_auth_plugin = self
            .session_vars()
            .get_global("default_authentication_plugin")
            .map_err(DriverError::from)?;
        let null_or = |value: Option<i64>| value.map_or_else(|| "NULL".to_owned(), |value| value.to_string());
        let mut values = Vec::new();
        let mut history_values = Vec::new();
        let mut users: Vec<(&str, &str)> = Vec::with_capacity(specs.len());
        for (user, host, auth, _) in specs {
            let (user, host) = (*user, *host);
            self.username_policy().validate_username(user)?;
            if user.len() > tidb_parser::auth::USER_NAME_MAX_LENGTH {
                return Err(tidb_planner::preprocess::wrong_string_length_error(
                    user,
                    "user name",
                    tidb_parser::auth::USER_NAME_MAX_LENGTH,
                )
                .into());
            }
            if user.is_empty() && pl_options.password_expired == "Y" {
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_PASSWORD_EXPIRE_ANONYMOUS_USER.gen_with_stack_by_args(&[]),
                ));
            }
            if host.len() > tidb_parser::auth::HOST_NAME_MAX_LENGTH {
                return Err(tidb_planner::preprocess::wrong_string_length_error(
                    host,
                    "host name",
                    tidb_parser::auth::HOST_NAME_MAX_LENGTH,
                )
                .into());
            }
            if self.user_exists(user, host)? {
                let account = format!("'{user}'@'{host}'");
                if !if_not_exists {
                    let operation = if is_create_role { "CREATE ROLE" } else { "CREATE USER" };
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_CANNOT_USER.gen_with_stack_by_args(&[operation.into(), account.into()]),
                    ));
                }
                self.append_sql_warning(tidb_context::SqlWarn::raised(
                    tidb_context::WarningLevel::Note,
                    tidb_infoschema::infoschema_errors::ERR_USER_ALREADY_EXISTS.gen_with_stack_by_args(&[account.into()]),
                ));
                continue;
            }
            let (auth_plugin, password) = match auth {
                None => (default_auth_plugin.as_str(), ""),
                Some(tidb_ast::CreateUserAuth::By(password)) => (default_auth_plugin.as_str(), password.as_str()),
                Some(tidb_ast::CreateUserAuth::With { plugin, credential }) => (
                    plugin.as_str(),
                    // Go validates `AuthOpt.AuthString`, which `AS '<hash>'` leaves empty.
                    match credential {
                        None | Some(tidb_ast::CreateUserCredential::As(_)) => "",
                        Some(tidb_ast::CreateUserCredential::By(password)) => password.as_str(),
                    },
                ),
            };
            // Validate the strength of the password if necessary
            if !is_create_role && tidb_mysql::is_auth_plugin_clear_text(auth_plugin) {
                self.validate_password_if_enabled(password)?;
            }
            let (pwd, auth_plugin) = Self::resolve_auth_string_and_plugin(*auth, &default_auth_plugin)?;
            let mut record_token_issuer = token_issuer;
            if !record_token_issuer.is_empty() && auth_plugin != tidb_mysql::consts::AuthTiDBAuthToken {
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    format!("TOKEN_ISSUER is not needed for '{auth_plugin}' user"),
                ));
                record_token_issuer = "";
            } else if record_token_issuer.is_empty() && auth_plugin == tidb_mysql::consts::AuthTiDBAuthToken {
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    "TOKEN_ISSUER is needed for 'tidb_auth_token' user, please use 'alter user' to declare it".to_owned(),
                ));
            }
            let host_name = host.to_lowercase();
            let reuse_time = (pl_options.password_reuse_interval_change
                && pl_options.password_reuse_interval != NOT_SPECIFIED)
                .then_some(pl_options.password_reuse_interval);
            let history = (pl_options.password_history_change && pl_options.password_history != NOT_SPECIFIED)
                .then_some(pl_options.password_history);
            values.push(format!(
                "({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                sql_str(&host_name),
                sql_str(user),
                sql_str(&pwd),
                sql_str(&auth_plugin),
                sql_str(&user_attributes_str),
                sql_str(pl_options.lock_account),
                sql_str(record_token_issuer),
                sql_str(pl_options.password_expired),
                null_or(pl_options.password_lifetime),
                max_user_connections,
                null_or(reuse_time),
                null_or(history),
            ));
            // The empty password does not count in the password history and is subject to reuse at any time.
            if save_passwd_history && !pwd.is_empty() && !auth_plugin.eq_ignore_ascii_case(tidb_mysql::consts::AuthTiDBAuthToken) {
                history_values.push(format!("({}, {}, {})", sql_str(&host_name), sql_str(user), sql_str(&pwd)));
            }
            users.push((user, host));
        }
        if users.is_empty() {
            return Ok(());
        }
        self.run_user_table_write(&format!(
            "INSERT INTO mysql.user (Host, User, authentication_string, plugin, user_attributes, Account_locked, \
             Token_issuer, Password_expired, Password_lifetime, Max_user_connections, Password_reuse_time, \
             Password_reuse_history) VALUES {}",
            values.join(",")
        ))?;
        if !history_values.is_empty() {
            self.run_user_table_write(&format!(
                "INSERT INTO mysql.password_history (Host, User, Password) VALUES {}",
                history_values.join(",")
            ))?;
        }
        if !priv_data.is_empty() {
            let rows: Vec<String> = users
                .iter()
                .map(|(user, host)| format!("({}, {}, {})", sql_str(host), sql_str(user), sql_str(&priv_data)))
                .collect();
            self.run_user_table_write(&format!(
                "INSERT IGNORE INTO mysql.global_priv (Host, User, Priv) VALUES {}",
                rows.join(",")
            ))?;
        }
        // Go: `NotifyUpdatePrivilege(userIdentityToUserList(users))`, the
        // accounts this statement created.
        self.notify_update_privilege(users.iter().map(|(user, _)| (*user).to_owned()).collect())
    }

    /// Go `whetherSavePasswordHistory`.
    fn whether_save_password_history(&self, pl_options: &PasswordOrLockOptionsInfo) -> Result<bool, DriverError> {
        let global = |name: &str| -> Result<i64, DriverError> {
            self.session_vars()
                .get_global(name)
                .map_err(DriverError::from)?
                .parse::<i64>()
                .map_err(|error| DriverError::Exec(crate::ExecError::internal(format!("invalid {name}: {error}"))))
        };
        // If the user specifies a default, read the global variable.
        let passwd_save_num = if pl_options.password_history_change && pl_options.password_history != NOT_SPECIFIED {
            pl_options.password_history
        } else {
            global("password_history")?
        };
        let passwd_save_time =
            if pl_options.password_reuse_interval_change && pl_options.password_reuse_interval != NOT_SPECIFIED {
                pl_options.password_reuse_interval
            } else {
                global("password_reuse_interval")?
            };
        Ok(passwd_save_time > 0 || passwd_save_num > 0)
    }

    /// `GRANT <role> [, ...] TO <account> [, ...]`: one `mysql.role_edges`
    /// row per pair. Go validates every ROLE first (`ErrGrantRole`/3523 for a
    /// role with no account row) and only then every target account
    /// (`ErrCannotUser`/1396), so a statement naming both an unknown role and
    /// an unknown user reports the ROLE (captured order).
    ///
    /// Nothing rejects a self-grant or a cycle: `GRANT r1 TO r1` reports OK
    /// (captured).
    fn grant_role_stmt(
        &mut self,
        grant: &tidb_ast::GrantRoleStmt,
    ) -> Result<(), DriverError> {
        let roles = self.resolve_roles(&grant.roles, |role, host| {
            DriverError::from(
                tidb_exeerrors::ERR_GRANT_ROLE.gen_with_stack_by_args(&[
                    format!("`{}`@`{}`", role.to_owned(), host.to_owned()).into(),
                ]),
            )
        })?;
        let grantees = self.resolve_role_grantees(&grant.users, "GRANT ROLE")?;
        for grantee in &grantees {
            for role in &roles {
                self.mirror_role_edge((&role.0, &role.1), (&grantee.0, &grantee.1), true)?;
            }
        }
        Ok(())
    }

    /// `REVOKE <role> [, ...] FROM <account> [, ...]`. Unlike `GRANT`, a
    /// missing ROLE here reports `ErrCannotUser`/1396 -- backtick-quoted, as
    /// `auth.RoleIdentity.String` prints it -- rather than 3523. Revoking a
    /// role the account never held is a silent no-op (captured).
    fn revoke_role_stmt(
        &mut self,
        revoke: &tidb_ast::RevokeRoleStmt,
    ) -> Result<(), DriverError> {
        let roles = self.resolve_roles(&revoke.roles, |role, host| {
            DriverError::from(
                tidb_exeerrors::ERR_CANNOT_USER.gen_with_stack_by_args(&[
                    "REVOKE ROLE".into(),
                    (format!("`{role}`@`{host}`")).into(),
                ]),
            )
        })?;
        let grantees = self.resolve_role_grantees(&revoke.users, "REVOKE ROLE")?;
        for grantee in &grantees {
            for role in &roles {
                self.mirror_role_edge((&role.0, &role.1), (&grantee.0, &grantee.1), false)?;
            }
        }
        // Go drops a revoked role from the CURRENT session's active set in
        // the same statement, so a session cannot keep using privileges it
        // no longer holds.
        if let Some((user, host)) = self.current_identity() {
            let account = (user.to_owned(), host.to_owned());
            if grantees.contains(&account) {
                Arc::make_mut(&mut self.session_vars_mut().active_roles).retain(|role| !roles.contains(role));
            }
        }
        Ok(())
    }

    /// `SET DEFAULT ROLE <selection> TO <account> [, ...]`: replaces each
    /// account's `mysql.default_roles` rows (never merges -- captured:
    /// `SET DEFAULT ROLE r1` after `ALL` leaves r1 alone).
    ///
    /// `ALL` means every role granted to THAT account, resolved per account.
    /// A named role that the account does not hold reports 3530, the same
    /// gate `SET ROLE` uses.
    fn set_default_role_stmt(
        &mut self,
        set_default: &tidb_ast::SetDefaultRoleStmt,
    ) -> Result<(), DriverError> {
        let Some(registry) = self.privilege_registry().cloned() else {
            return Err(DriverError::unsupported(
                "SET DEFAULT ROLE requires a server front end with a privilege registry",
            ));
        };
        let sole_current = set_default.users.len() == 1
            && set_default
                .users
                .first()
                .zip(self.current_identity())
                .is_some_and(|(spec, current)| spec.user == current.0 && spec.host == current.1);
        // Go `executeSetDefaultRole` (`executor/simple.go` around line 445):
        // setting one's OWN default roles needs no privilege at all;
        // anything else needs `UPDATE` on `mysql.default_roles`, else the
        // global `CREATE USER` privilege.
        if !sole_current
            && !self.has_scoped_privilege(
                tidb_mysql::consts::SystemDB,
                tidb_mysql::consts::DefaultRoleTable,
                tidb_mysql::UpdatePriv,
            )
            && !self.has_scoped_privilege("", "", tidb_mysql::CreateUserPriv)
        {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["CREATE USER".into()]),
            ));
        }
        // Only after the authorization gate does Go disclose whether a
        // non-current target or explicit role exists.
        //
        // Two storage-only paths do not require a `mysql.user` cache row:
        // NONE in the ordinary deployment mode, and every form targeting the
        // sole current user by its written, explicit identity. Go deliberately
        // keeps the CURRENT_USER AST pseudo-user's empty username/hostname in
        // this statement: NONE deletes `@` as a no-op, while ALL/regular fail
        // the ordinary target-existence check for `@`.
        //
        // Go's `userExistsWithRetryVariants` rewrites each target (and, for
        // explicit roles, each role) to the username-policy variant it finds,
        // so every later step names the stored account.
        let policy = self.username_policy();
        let accounts = if sole_current {
            set_default
                .users
                .iter()
                .map(|spec| (spec.user.clone(), spec.host.clone()))
                .collect()
        } else if matches!(&set_default.selection, tidb_ast::DefaultRoleSelection::None) {
            set_default
                .users
                .iter()
                .map(|spec| {
                    let mut user = spec.user.clone();
                    // Go `setDefaultRoleNone`: in Starter mode the lookup
                    // only resolves the name; a missing account is no error.
                    if tidb_config_deploymode::is_starter() {
                        super::account_tables::retry_username_variants(&policy, &mut user, |user| {
                            Ok(registry.user_exists(user, &spec.host))
                        })?;
                    }
                    Ok((user, spec.host.clone()))
                })
                .collect::<Result<Vec<_>, DriverError>>()?
        } else {
            set_default
                .users
                .iter()
                .map(|spec| {
                    let mut user = spec.user.clone();
                    if super::account_tables::retry_username_variants(&policy, &mut user, |user| {
                        Ok(registry.user_exists(user, &spec.host))
                    })? {
                        Ok((user, spec.host.clone()))
                    } else {
                        Err(DriverError::from(
                            tidb_exeerrors::ERR_CANNOT_USER
                                .gen_with_stack_by_args(&[
                                    "SET DEFAULT ROLE".into(),
                                    (format!("{}@{}", spec.user, spec.host)).into(),
                                ]),
                        ))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut resolved_roles = match &set_default.selection {
            tidb_ast::DefaultRoleSelection::Roles(roles) => roles.clone(),
            _ => Vec::new(),
        };
        if matches!(
            &set_default.selection,
            tidb_ast::DefaultRoleSelection::Roles(_)
        ) && !sole_current
        {
            for spec in &mut resolved_roles {
                let (mut role, host) = role_identity(spec);
                if !self.user_exists_with_retry_variants(&mut role, &host)? {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_CANNOT_USER
                            .gen_with_stack_by_args(&[
                                "SET DEFAULT ROLE".into(),
                                (format!("`{role}`@`{host}`")).into(),
                            ]),
                    ));
                }
                spec.role = role;
            }
        }
        // Go performs this replacement in one transaction. Resolve every
        // account's complete replacement first so a later 3530 cannot publish
        // an earlier account's default roles before the statement fails.
        let mut replacements = Vec::with_capacity(accounts.len());
        for account in &accounts {
            let roles = match &set_default.selection {
                tidb_ast::DefaultRoleSelection::None => Vec::new(),
                tidb_ast::DefaultRoleSelection::All => registry.granted_roles(account),
                tidb_ast::DefaultRoleSelection::Roles(_) => {
                    let roles = &resolved_roles;
                    // Go's skip-grant manager makes `FindEdge` return false:
                    // an explicit role therefore reports 3530 even when the
                    // storage row exists. `ALL` and `NONE` remain storage
                    // operations and deliberately take the arms above.
                    if self.privilege_checks_bypassed() {
                        let role = roles
                            .first()
                            .map(role_identity)
                            .expect("the parser requires at least one explicit default role");
                        return Err(DriverError::from(
                            tidb_exeerrors::ERR_ROLE_NOT_GRANTED
                                .gen_with_stack_by_args(&[
                                    format!("`{}`@`{}`", role.0, role.1).into(),
                                    format!("{}@{}", account.0.clone(), account.1.clone()).into(),
                                ]),
                        ));
                    }
                    self.granted_roles_or_error(&registry, account, roles)?
                }
            };
            replacements.push(roles);
        }
        // Go `setDefaultRoleNone` / `setDefaultRoleRegular` /
        // `setDefaultRoleAll`.
        for (account, roles) in accounts.iter().zip(&replacements) {
            let roles = match &set_default.selection {
                tidb_ast::DefaultRoleSelection::All => None,
                _ => Some(roles.as_slice()),
            };
            self.mirror_default_roles(&account.0, &account.1, roles)?;
        }
        Ok(())
    }

    /// Resolves written role identities to accounts, requiring each to have
    /// an account row. `missing` builds the error, because `GRANT` and
    /// `REVOKE` report a missing role differently (3523 vs 1396).
    fn resolve_roles(
        &self,
        roles: &[tidb_ast::RoleIdentity],
        missing: impl Fn(&str, &str) -> DriverError,
    ) -> Result<Vec<tidb_privilege::Account>, DriverError> {
        let Some(registry) = self.privilege_registry() else {
            return Err(DriverError::unsupported(
                "roles require a server front end with a privilege registry",
            ));
        };
        // Go `userExistsWithRetryVariants` rewrites each role to the
        // username-policy variant it finds.
        let policy = self.username_policy();
        roles
            .iter()
            .map(|spec| {
                let (mut role, host) = role_identity(spec);
                if super::account_tables::retry_username_variants(&policy, &mut role, |role| {
                    Ok(registry.user_exists(role, &host))
                })? {
                    Ok((role, host))
                } else {
                    Err(missing(&role, &host))
                }
            })
            .collect()
    }

    /// Resolves the accounts a role statement targets, requiring each to
    /// exist (`ErrCannotUser` naming `operation`, with the account printed
    /// bare as `user@host`).
    fn resolve_role_grantees(
        &self,
        users: &[tidb_ast::UserSpec],
        operation: &'static str,
    ) -> Result<Vec<tidb_privilege::Account>, DriverError> {
        let Some(registry) = self.privilege_registry().cloned() else {
            return Err(DriverError::unsupported(
                "roles require a server front end with a privilege registry",
            ));
        };
        // Go `userExistsWithRetryVariants` rewrites each account to the
        // username-policy variant it finds.
        let policy = self.username_policy();
        users
            .iter()
            .map(|spec| {
                let (mut user, host) = self.resolve_account(spec)?;
                if super::account_tables::retry_username_variants(&policy, &mut user, |user| {
                    Ok(registry.user_exists(user, &host))
                })? {
                    Ok((user, host))
                } else {
                    Err(DriverError::from(
                        tidb_exeerrors::ERR_CANNOT_USER
                            .gen_with_stack_by_args(&[
                                operation.into(),
                                (format!("{user}@{host}")).into(),
                            ]),
                    ))
                }
            })
            .collect()
    }

    /// Resolves roles that must be granted DIRECTLY to `account`, which is
    /// the gate `SET ROLE` and `SET DEFAULT ROLE` share.
    fn granted_roles_or_error(
        &self,
        registry: &tidb_privilege::PrivilegeRegistry,
        account: &tidb_privilege::Account,
        roles: &[tidb_ast::RoleIdentity],
    ) -> Result<Vec<tidb_privilege::Account>, DriverError> {
        roles
            .iter()
            .map(|spec| {
                let role = role_identity(spec);
                // Go `checker.FindEdge` reads the privilege cache: a role edge
                // written into `mysql.role_edges` directly counts only after
                // FLUSH PRIVILEGES (asked of the Go server: 3530 before it).
                let cache = registry;
                if cache.find_role(account, &role) {
                    Ok(role)
                } else {
                    Err(DriverError::from(
                        tidb_exeerrors::ERR_ROLE_NOT_GRANTED
                            .gen_with_stack_by_args(&[
                                format!("`{}`@`{}`", role.0.clone(), role.1.clone()).into(),
                                format!("{}@{}", account.0.clone(), account.1.clone()).into(),
                            ]),
                    ))
                }
            })
            .collect()
    }

    /// `CREATE USER`'s
    /// `IDENTIFIED WITH <plugin> [BY '<password>' | AS '<hash>']` form.
    ///
    /// Returns the account's `(authentication_string, plugin)` pair. An
    /// unrecognized plugin name is Go's `ErrPluginIsNotLoaded` (1524): this
    /// checks both built-in names and Go's registered extension plugins. A missing
    /// `IDENTIFIED` clause uses the live `default_authentication_plugin` and
    /// an empty authentication string, as Go's account executor does.
    fn resolve_auth_string_and_plugin(
        auth: Option<&tidb_ast::CreateUserAuth>,
        default_plugin: &str,
    ) -> Result<(String, String), DriverError> {
        if let Some(tidb_ast::CreateUserAuth::With { plugin, .. }) = auth {
            super::account_password::require_auth_plugin(plugin)?;
        }
        Self::encode_auth_string(auth, default_plugin)
    }

    /// Go `encodePasswordWithPlugin` and the plugin it encoded for. A plugin
    /// the server does not have hashes its password the native way.
    fn encode_auth_string(
        auth: Option<&tidb_ast::CreateUserAuth>,
        default_plugin: &str,
    ) -> Result<(String, String), DriverError> {
        match auth {
            None => Ok((String::new(), default_plugin.to_owned())),
            Some(tidb_ast::CreateUserAuth::By(password)) => Ok((
                tidb_privilege::encode_password_for_plugin(
                    default_plugin,
                    &tidb_privilege::PluginCredential::By(password),
                )?,
                default_plugin.to_owned(),
            )),
            Some(tidb_ast::CreateUserAuth::With { plugin, credential }) => {
                let hash_text;
                let credential = match credential {
                    None => tidb_privilege::PluginCredential::None,
                    Some(tidb_ast::CreateUserCredential::By(password)) => {
                        tidb_privilege::PluginCredential::By(password)
                    }
                    Some(tidb_ast::CreateUserCredential::As(hash)) => {
                        // Go writes a hash's bytes into a text column, which
                        // stores `?` for each one that is not UTF-8.
                        hash_text = hash.replace(tidb_hack::raw_bytes::is_escape, "?");
                        tidb_privilege::PluginCredential::As(&hash_text)
                    }
                };
                let auth_string = tidb_privilege::encode_password_for_plugin(plugin, &credential)?;
                Ok((auth_string, plugin.clone()))
            }
        }
    }

    /// `RENAME USER <old> TO <new> [, ...]`. Go's `executeRenameUser` moves
    /// the `mysql.user` row -- authentication string included -- along with
    /// every `mysql.db`/`mysql.tables_priv` row keyed by the old identity
    /// (captured: after the rename the new account holds all three scoped
    /// grant lines and the old one reports `ErrNonexistingGrant`), and
    /// reports `ErrCannotUser` for a missing source or an occupied target.
    fn rename_user_stmt(
        &mut self,
        pairs: &[tidb_ast::RenameUserPair],
    ) -> Result<(), DriverError> {
        let Some(registry) = self.privilege_registry().cloned() else {
            return Err(DriverError::unsupported(
                "RENAME USER requires a server front end with a privilege registry",
            ));
        };
        let mut resolved = Vec::with_capacity(pairs.len());
        for pair in pairs {
            resolved.push((
                self.resolve_account(&pair.old_user)?,
                self.resolve_account(&pair.new_user)?,
            ));
        }
        // Go renames every pair inside ONE transaction and rolls all of them
        // back at the first pair whose source is missing or whose target is
        // taken -- each pair seeing the renames before it. Walk the pairs
        // over that running view first, so a failing statement renames
        // nothing.
        {
            let mut gone: Vec<(String, String)> = Vec::new();
            let mut added: Vec<(String, String)> = Vec::new();
            let exists = |account: &(String, String),
                          gone: &[(String, String)],
                          added: &[(String, String)]| {
                added.contains(account)
                    || (!gone.contains(account) && registry.user_exists(&account.0, &account.1))
            };
            for (old, new) in &resolved {
                // Go `executeRenameUser` checks the NEW name against the
                // username policy, then its lengths, before it looks either
                // account up.
                self.username_policy().validate_username(&new.0)?;
                if new.0.len() > tidb_parser::auth::USER_NAME_MAX_LENGTH {
                    return Err(tidb_planner::preprocess::wrong_string_length_error(
                        &new.0,
                        "user name",
                        tidb_parser::auth::USER_NAME_MAX_LENGTH,
                    ).into());
                }
                if new.1.len() > tidb_parser::auth::HOST_NAME_MAX_LENGTH {
                    return Err(tidb_planner::preprocess::wrong_string_length_error(
                        &new.1,
                        "host name",
                        tidb_parser::auth::HOST_NAME_MAX_LENGTH,
                    ).into());
                }
                let old_missing = !exists(old, &gone, &added);
                if old_missing || exists(new, &gone, &added) {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_CANNOT_USER
                            .gen_with_stack_by_args(&[
                                "RENAME USER".into(),
                                format!(
                                    "{}@{} TO {}@{} {}",
                                    old.0.clone(),
                                    old.1.clone(),
                                    new.0.clone(),
                                    new.1.clone(),
                                    if old_missing {
                                        "old did not exist"
                                    } else {
                                        "new did exist"
                                    }
                                )
                                .into(),
                            ]),
                    ));
                }
                added.retain(|account| account != old);
                gone.push(old.clone());
                gone.retain(|account| account != new);
                added.push(new.clone());
            }
        }
        for ((old_user, old_host), (new_user, new_host)) in resolved {
            // Go `renameUserHostInSystemTable` on `mysql.user`: the row moves
            // with the account, authentication string included.
            self.mirror_rename_user_row(&old_user, &old_host, &new_user, &new_host)?;
            self.mirror_rename_password_history(&old_user, &old_host, &new_user, &new_host)?;
            self.mirror_rename_user_privileges(&old_user, &old_host, &new_user, &new_host)?;
        }
        Ok(())
    }

    /// Resolves one written account identity, expanding the `CURRENT_USER`
    /// pseudo-user to the session's own identity as Go does.
    fn resolve_account(
        &self,
        spec: &tidb_ast::UserSpec,
    ) -> Result<(String, String), DriverError> {
        if spec.current_user {
            return self.own_account();
        }
        Ok((spec.user.clone(), spec.host.clone()))
    }

    /// The session's own account identity. A session with no authenticated
    /// identity is an in-process one with no front end, which has no account
    /// to name.
    fn own_account(&self) -> Result<(String, String), DriverError> {
        let (user, host) = self.current_identity().ok_or(DriverError::unsupported(
            "CURRENT_USER requires a session with an authenticated identity",
        ))?;
        Ok((user.to_owned(), host.to_owned()))
    }

    /// `DROP USER` / `DROP ROLE` at the GLOBAL scope this tier models. Go's
    /// `executeDropUser` checks every named account exists BEFORE dropping
    /// any of them, rolling the whole statement back and reporting every
    /// missing account together if one is missing.
    ///
    /// `is_role` selects the operation name the failure message prints and
    /// NOTHING else: Go does not check that the account is really a role, so
    /// `DROP ROLE` on a plain user and `DROP USER` on a role both succeed
    /// (captured). One row, one delete.
    fn drop_user_stmt(
        &mut self,
        is_role: bool,
        if_exists: bool,
        users: &[tidb_ast::UserSpec],
    ) -> Result<(), DriverError> {
        self.require_drop_user_privilege(is_role)?;
        // Go `executeDropUser` evaluates both once, before walking targets.
        let privileges = (
            self.has_dynamic_privilege("SYSTEM_USER", false),
            self.has_dynamic_privilege("RESTRICTED_USER_ADMIN", false),
        );
        // Go walks the accounts in order inside one transaction: the first
        // missing account (without IF EXISTS) stops the walk and is the only
        // one the error names, a missing one under IF EXISTS is Note 3162,
        // and a `SYSTEM_USER` target rolls everything back. Checking all of
        // it before the first delete reproduces that rollback.
        for spec in users {
            if !self.user_exists(&spec.user, &spec.host)? {
                let account = format!("{}@{}", spec.user, spec.host);
                if !if_exists {
                    return Err(if is_role {
                        DriverError::from(
                            tidb_exeerrors::ERR_CANNOT_USER
                                .gen_with_stack_by_args(&["DROP ROLE".into(), account.into()]),
                        )
                    } else {
                        DriverError::from(
                            tidb_exeerrors::ERR_CANNOT_USER
                                .gen_with_stack_by_args(&["DROP USER".into(), account.into()]),
                        )
                    });
                }
                self.append_sql_warning(tidb_context::SqlWarn::raised(
                    tidb_context::WarningLevel::Note,
                    tidb_infoschema::infoschema_errors::ERR_USER_DROP_EXISTS
                        .gen_with_stack_by_args(&[account.into()]),
                ));
            }
            self.require_system_user_privilege_over(&spec.user, &spec.host, privileges)?;
        }
        for spec in users {
            // Go `executeDropUser` deletes from every table, also for a
            // target without a `mysql.user` row (under IF EXISTS), whose
            // leftover grants a later user of that name would inherit.
            self.mirror_drop_user_row(&spec.user, &spec.host)?;
            self.mirror_delete_password_history(&spec.user, &spec.host)?;
            self.mirror_drop_user_privileges(&spec.user, &spec.host)?;
        }
        // A dropped role stops being active in THIS session too; the edge it
        // was activated through is gone, so keeping it would confer
        // privileges from a row that no longer exists.
        Arc::make_mut(&mut self.session_vars_mut().active_roles).retain(|(role, host)| {
            !users
                .iter()
                .any(|spec| &spec.user == role && &spec.host == host)
        });
        Ok(())
    }

    /// Go's `grant.go` GLOBAL/DATABASE/TABLE privileges and shared REQUIRE
    /// policy. Dynamic privileges are global; columns use the table owner.
    ///
    /// `WITH GRANT OPTION` is just `mysql.GrantPriv` ORed into the same
    /// scope's privilege mask, which is why it works identically at all
    /// three scopes and why `REVOKE GRANT OPTION ON <level>` (an ordinary
    /// privilege name) clears exactly that scope's bit.
    fn grant_stmt(
        &mut self,
        grant: &tidb_ast::GrantStmt,
    ) -> Result<(), DriverError> {
        self.check_grant_table_level(grant)?;
        if let Some(users) = self.resolve_current_users(&grant.users)? {
            return self.grant_stmt(&tidb_ast::GrantStmt { users, ..grant.clone() });
        }
        // Go's GrantExec / RevokeExec never read `ObjectType`: `ON TABLE`,
        // `ON FUNCTION` and `ON PROCEDURE` name the same table-level target.
        let with_grant = if grant.with_grant {
            tidb_mysql::GrantPriv.bit()
        } else {
            0
        };
        // Go grantGlobalPriv shares CREATE/ALTER USER's policy producer.
        // Privilege/target validation precedes policy validation and mutation.
        // An omitted REQUIRE leaves the account's existing policy untouched.
        let load_tls_policy = || {
            (!grant.tls_options.is_empty())
                .then(|| tls_policy_of(&grant.tls_options))
                .transpose()
        };
        let tls_policy;
        // Go's GRANT is ATOMIC across its user list: the executor writes
        // every row inside one transaction and rolls the whole statement
        // back when a grantee is missing (captured, `executor/grant`'s
        // TestGrantPrivilegeAtomic: `grant ... to r1, r2, r4` with `r4`
        // absent leaves r1 and r2 at 'N'). Resolve all accounts once,
        // before any privilege or registry write.
        //
        // Go `GrantExec.Next` creates a missing grantee inside that same
        // transaction when `NO_AUTO_CREATE_USER` is unset (5.7 compatibility):
        // `INSERT INTO mysql.user (Host, User, authentication_string, plugin)`
        // with `default_authentication_plugin`. The accounts to create are
        // collected here and written only after every check has passed.
        let no_auto_create_user = self.session_vars().sql_mode().has_no_auto_create_user_mode();
        // Go's user lookup rewrites each grantee's name in place to the
        // username-policy variant it finds; every later step uses `users`.
        let mut users = grant.users.clone();
        // Go checks every grantee before the privileges it grants them.
        let missing = self.grantees_missing(&mut users, no_auto_create_user)?;
        match &grant.level {
            tidb_ast::GrantLevel::Global => {
                let (static_mask, dynamic) = self.split_global_privs(&grant.privileges, true)?;
                // `WITH GRANT OPTION` sets the
                // account's `mysql.user.Grant_priv` only when the statement
                // named at least one NON-dynamic privilege. A grant of
                // dynamic privileges alone records the grant option on each
                // `global_grants` row instead, leaving the account's own
                // `GRANT OPTION` untouched -- "with DYNAMIC privileges the
                // GRANT OPTION is individually grantable, and not a global
                // property of the user".
                let names_static = contains_non_dynamic_priv(&grant.privileges);
                let mask = static_mask | if names_static { with_grant } else { 0 };
                self.grant_column_list_outside_table_scope(grant, None)?;
                tls_policy = load_tls_policy()?;
                self.create_grantees(&users, &missing)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    // Go `grant.go` `composeGlobalPrivUpdate`: the same bits
                    // flip the account's `mysql.user` privilege columns to
                    // `'Y'`. Dynamic privileges live in `global_grants`, not
                    // here, so only the static mask is mirrored.
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_global_priv_columns(&user, &host, mask, true)?;
                    // Go `grantDynamicPriv`: one `mysql.global_grants` row
                    // per dynamic privilege.
                    for name in &dynamic {
                        self.mirror_dynamic_priv(&user, &host, name, Some(grant.with_grant))?;
                    }
                }
            }
            tidb_ast::GrantLevel::Database(database) => {
                let database = self.get_target_schema_name(self.resolve_grant_database(database.as_deref())?)?;
                let privs = self.resolve_scoped_privs(&grant.privileges, ScopeKind::Database)?;
                let mask = privs.iter().fold(0u64, |mask, priv_| mask | priv_.bit()) | with_grant;
                self.grant_column_list_outside_table_scope(grant, Some(&database))?;
                tls_policy = load_tls_policy()?;
                self.create_grantees(&users, &missing)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_db_privs(&user, &host, &database, mask, true)?;
                }
            }
            tidb_ast::GrantLevel::Table { database, table } => {
                let database = self.get_target_schema_name(self.resolve_grant_database(database.as_deref())?)?;
                let TableScopePrivs {
                    table: privs,
                    columns,
                } = self.resolve_table_scope_privs(&grant.privileges)?;
                // Go's `checkAndInitColumnPriv` resolves every named column
                // against the table and reports `Unknown column: <name>`
                // when it is absent, so a `GRANT` naming a bad column stores
                // nothing at all (captured). Resolving up front also
                // normalises the spelling to the table's own: `GRANT SELECT
                // (A)` prints back as `SELECT(a)`.
                let columns = self.resolve_grant_columns(&database, table, &columns)?;
                let target = self.lock_catalog()?.table_info_by_name(&database, table).map(|(_, info)| info.read().clone_like_go());
                // Go `e.Level.TableName = tbl.Meta().Name.O`: `t` and `T`
                // write to the same privilege row.
                let table = target.as_ref().map_or(table.as_str(), |target| target.name.original());
                tls_policy = load_tls_policy()?;
                // Go `GrantExec.Next` appends a GRANT element under `WITH
                // GRANT OPTION`; `ALL` is told apart because Go's
                // `composeTablePrivUpdateForGrant` replaces the sets for it.
                let table_all = grant
                    .privileges
                    .iter()
                    .any(|privilege| privilege.name == "ALL" && privilege.columns.is_empty());
                let mut table_privs_written = privs.clone();
                if with_grant != 0 {
                    table_privs_written.push(tidb_mysql::GrantPriv);
                }
                self.create_grantees(&users, &missing)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    // The TABLE row is created even by a column-only grant
                    // (Go's `checkAndInitTablePriv` runs for every TABLE-level
                    // GRANT), which is what later lets `REVOKE` on that table
                    // get past its "no such grant" check.
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_table_privs(
                        &user,
                        &host,
                        &database,
                        table,
                        &table_privs_written,
                        table_all.then(|| table_privs_for_grant_target(target.as_ref())),
                        true,
                    )?;
                    self.mirror_column_privs(&user, &host, &database, table, &columns, true)?;
                }
            }
        }
        if let Some(policy) = tls_policy {
            for spec in &users {
                self.mirror_global_priv(
                    &spec.user.user,
                    &spec.user.host,
                    &policy,
                    super::account_tables::GlobalPrivWrite::Grant,
                )?;
            }
        }
        Ok(())
    }

    /// `users` with `CURRENT_USER` replaced by the session's own account (Go
    /// `sessVars.User.AuthUsername`/`AuthHostname`); `None` when none names it.
    fn resolve_current_users(
        &self,
        users: &[tidb_ast::CreateUserSpec],
    ) -> Result<Option<Vec<tidb_ast::CreateUserSpec>>, DriverError> {
        if !users.iter().any(|spec| spec.user.current_user) {
            return Ok(None);
        }
        let (user, host) = self.own_account()?;
        let mut resolved = users.to_vec();
        for spec in resolved.iter_mut().filter(|spec| spec.user.current_user) {
            spec.user = tidb_ast::UserSpec { current_user: false, user: user.clone(), host: host.clone() };
        }
        Ok(Some(resolved))
    }

    /// Go `GrantExec.Next`'s checks of a table or column level GRANT, which
    /// come before `NewTxnInStmt`: a GRANT they refuse leaves the open
    /// transaction as it is.
    fn check_grant_table_level(&self, grant: &tidb_ast::GrantStmt) -> Result<(), DriverError> {
        let tidb_ast::GrantLevel::Table { database, table } = &grant.level else {
            return Ok(());
        };
        let explicit_database = database.is_some();
        let database = self.get_target_schema_name(self.resolve_grant_database(database.as_deref())?)?;
        // A dynamic privilege is refused later, for its level.
        let privileges: Vec<tidb_ast::GrantPrivilege> =
            grant.privileges.iter().filter(|privilege| !privilege.dynamic).cloned().collect();
        self.resolve_table_scope_privs(&privileges)?;
        let catalog = self.lock_catalog()?;
        // Go allows a GRANT on a table that does not exist only when the
        // privilege list includes `CREATE` (issues #28533, #29268).
        // The database a statement names must exist even then.
        let creates = privileges.iter().any(|privilege| matches!(privilege.name.as_str(), "ALL" | "CREATE"));
        if (!creates && catalog.shared_table_in(&database, table).is_none())
            || (explicit_database && catalog.schema_by_name(&database).is_none())
        {
            return Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(&database).into(), table.into()]),
            ));
        }
        match catalog.table_info_by_name(&database, table) {
            Some((_, info)) => validate_grant_on_special_mview_object(&info.read(), &grant.privileges),
            None => Ok(()),
        }
    }

    /// Go `GrantExec.Next`'s `userExists` pass: the positions of the
    /// grantees with no account, refused under `NO_AUTO_CREATE_USER`.
    ///
    /// Go `userExistsWithRetryVariants` rewrites each grantee to the
    /// username-policy variant it finds, and a grantee to be created must
    /// pass `ValidateUsername` (`executor/grant.go:181-189`).
    fn grantees_missing(
        &mut self,
        users: &mut [tidb_ast::CreateUserSpec],
        no_auto_create_user: bool,
    ) -> Result<Vec<usize>, DriverError> {
        let mut missing = Vec::new();
        for (position, spec) in users.iter_mut().enumerate() {
            if !self.user_exists_with_retry_variants(&mut spec.user.user, &spec.user.host)? {
                if no_auto_create_user {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_CANT_CREATE_USER_WITH_GRANT.gen_with_stack_by_args(&[]),
                    ));
                }
                self.username_policy().validate_username(&spec.user.user)?;
                missing.push(position);
            }
        }
        Ok(missing)
    }

    /// Go `RevokeExec.Next`: every revokee must have an account
    /// (`Unknown user`). Go `userExistsWithRetryVariants`
    /// (`executor/revoke.go:106`) rewrites each revokee to the
    /// username-policy variant it finds.
    fn revokees_exist(&mut self, users: &mut [tidb_ast::CreateUserSpec]) -> Result<(), DriverError> {
        for spec in users {
            if !self.user_exists_with_retry_variants(&mut spec.user.user, &spec.user.host)? {
                return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!(
                    "Unknown user: {}@{}",
                    spec.user.user, spec.user.host
                ))));
            }
        }
        Ok(())
    }

    /// Go `GrantExec.Next`'s implicit account creation: each missing grantee
    /// gets a `mysql.user` row carrying only its host, name, encoded password
    /// and plugin (`IDENTIFIED BY` in the GRANT, else
    /// `default_authentication_plugin`).
    fn create_grantees(
        &mut self,
        users: &[tidb_ast::CreateUserSpec],
        missing: &[usize],
    ) -> Result<(), DriverError> {
        if missing.is_empty() {
            return Ok(());
        }
        let default_plugin = self
            .session_vars()
            .get_global("default_authentication_plugin")
            .map_err(DriverError::from)?;
        for &position in missing {
            let spec = &users[position];
            // Go's GRANT does not check that the plugin exists.
            let (auth_string, plugin) = Self::encode_auth_string(spec.auth.as_ref(), &default_plugin)?;
            let (user, host) = (spec.user.user.as_str(), spec.user.host.as_str());
            let (user, host) = (user.to_owned(), host.to_owned());
            self.mirror_grant_created_user_row(&user, &host, &auth_string, &plugin)?;
        }
        Ok(())
    }

    /// `REVOKE <static privs> ON <level> FROM <user>...`. Go's `revoke.go`
    /// requires every named account to already exist (`errors.Errorf("Unknown
    /// user: %s", ...)`, captured); this tier does too.
    fn revoke_stmt(
        &mut self,
        revoke: &tidb_ast::RevokeStmt,
    ) -> Result<(), DriverError> {
        // Go's RevokeExec never reads `ObjectType` (see `grant_stmt`).
        let Some(registry) = self.privilege_registry().cloned() else {
            return Err(DriverError::unsupported(
                "REVOKE requires a server front end with a privilege registry",
            ));
        };
        // Go `RevokeExec.Next` names the session's own account for
        // `CURRENT_USER` (`sessVars.User.AuthUsername`/`AuthHostname`) before
        // it checks the account exists.
        if let Some(users) = self.resolve_current_users(&revoke.users)? {
            return self.revoke_stmt(&tidb_ast::RevokeStmt { users, ..revoke.clone() });
        }
        // Go's `checkDynamicPrivilegeUsage` runs before any row is touched
        // and names EVERY dynamic privilege in the statement, comma-joined,
        // in the one 3619 it raises.
        if !matches!(revoke.level, tidb_ast::GrantLevel::Global) {
            let dynamic: Vec<String> = revoke
                .privileges
                .iter()
                .filter(|privilege| privilege.dynamic)
                .map(|privilege| tidb_hack::go_to_upper(&privilege.name))
                .collect();
            if !dynamic.is_empty() {
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_ILLEGAL_PRIVILEGE_LEVEL
                        .gen_with_stack_by_args(&[(dynamic.join(",")).into()]),
                ));
            }
        }
        // Go's REVOKE is ATOMIC across its user list, like GRANT's rollback
        // (captured, `executor/grant`: `revoke all ... from r1, r2, r4, r3`
        // with `r4` absent reports "Unknown user" and r1/r2/r3 keep every
        // bit). Verified after each arm's privilege gate, before its first
        // registry write.
        //
        // The user lookup rewrites each revokee's name in place to the
        // username-policy variant it finds; every later step uses `users`.
        let mut users = revoke.users.clone();
        match &revoke.level {
            tidb_ast::GrantLevel::Global => {
                let (mask, dynamic) = self.split_global_privs(&revoke.privileges, false)?;
                self.revokees_exist(&mut users)?;
                let revoke_all_dynamic = revoke
                    .privileges
                    .iter()
                    .any(|privilege| privilege.name == "ALL");
                let unregistered: Vec<String> = dynamic
                    .iter()
                    .filter(|name| !tidb_privilege::is_dynamic_privilege(name))
                    .cloned()
                    .collect();
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    if !self.user_exists(user, host)? {
                        return Err(DriverError::from(tidb_terror::MysqlError::unknown(
                            format!("Unknown user: {}@{}", user.to_owned(), host.to_owned()),
                        )));
                    }
                    if revoke_all_dynamic {
                    }
                    // Go `revoke.go` `composeGlobalPrivUpdate(.., "N")`: the
                    // revoked bits flip the same `mysql.user` columns back.
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_global_priv_columns(&user, &host, mask, false)?;
                    // Go `revokeGlobalPriv` / `revokeDynamicPriv`.
                    if revoke_all_dynamic {
                        self.mirror_revoke_all_dynamic(&user, &host)?;
                    }
                    for name in &dynamic {
                        self.mirror_dynamic_priv(&user, &host, name, None)?;
                    }
                }
                // An unregistered name is a WARNING here, not the error
                // `GRANT` raises for it, and the delete still runs
                // (captured: the statement reports OK with a 3929 warning).
                for name in unregistered {
                    self.append_sql_warning(tidb_context::SqlWarn::raised(
                        tidb_context::WarningLevel::Warning,
                        tidb_exeerrors::ERR_DYNAMIC_PRIVILEGE_NOT_REGISTERED
                            .gen_with_stack_by_args(&[name.into()]),
                    ));
                }
            }
            tidb_ast::GrantLevel::Database(database) => {
                let database = self.resolve_grant_database(database.as_deref())?;
                let privs = self.resolve_scoped_privs(&revoke.privileges, ScopeKind::Database)?;
                let mask = privs.iter().fold(0u64, |mask, priv_| mask | priv_.bit());
                self.revokees_exist(&mut users)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    if !self.user_exists(user, host)? {
                        return Err(DriverError::from(tidb_terror::MysqlError::unknown(
                            format!("Unknown user: {}@{}", user.to_owned(), host.to_owned()),
                        )));
                    }
                    if !registry.db_user_exists(user, host, &database) {
                        return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!("There is no such grant defined for user '{}' on host '{}' on database {}", user.to_owned(), host.to_owned(), database.clone()))));
                    }
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_db_privs(&user, &host, &database, mask, false)?;
                }
            }
            tidb_ast::GrantLevel::Table { database, table } => {
                let database = self.resolve_grant_database(database.as_deref())?;
                let TableScopePrivs {
                    table: privs,
                    columns,
                } = self.resolve_table_scope_privs(&revoke.privileges)?;
                self.revokees_exist(&mut users)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    if !self.user_exists(user, host)? {
                        return Err(DriverError::from(tidb_terror::MysqlError::unknown(
                            format!("Unknown user: {}@{}", user.to_owned(), host.to_owned()),
                        )));
                    }
                    // Go checks the TABLE row's existence for every account
                    // BEFORE touching any row and before resolving a column
                    // name, so revoking a nonexistent column from an account
                    // with no grant on the table reports this and not
                    // `Unknown column` (captured).
                    if !registry.table_user_exists(user, host, &database, table) {
                        return Err(DriverError::from(tidb_terror::MysqlError::unknown(format!("There is no such grant defined for user '{}' on host '{}' on table {}.{}", user.to_owned(), host.to_owned(), database.clone(), table.clone()))));
                    }
                }
                // `REVOKE` resolves columns through `table.FindCol` too, but
                // only once the table rows are known to exist.
                let columns = self.resolve_grant_columns(&database, table, &columns)?;
                for spec in &users {
                    let user = spec.user.user.as_str();
                    let host = spec.user.host.as_str();
                    let (user, host) = (user.to_owned(), host.to_owned());
                    self.mirror_table_privs(&user, &host, &database, table, &privs, None, false)?;
                    self.mirror_column_privs(&user, &host, &database, table, &columns, false)?;
                }
            }
        }
        Ok(())
    }

    /// Go `GrantExec`'s `checkAndInitColumnPriv` for a privilege with a
    /// column list at DB or global scope: `getTargetSchemaAndTable` looks up
    /// the table named `""` in the level's database (the current one for
    /// `*.*`), so the grant fails with 1146 `Table 'db.' doesn't exist`, or
    /// `miss DB name for grant privilege` with no database at all.
    fn grant_column_list_outside_table_scope(
        &self,
        grant: &tidb_ast::GrantStmt,
        database: Option<&str>,
    ) -> Result<(), DriverError> {
        if grant.privileges.iter().all(|privilege| privilege.columns.is_empty()) {
            return Ok(());
        }
        let database = database.map(str::to_owned).unwrap_or_else(|| self.session_vars().current_db.clone());
        if database.is_empty() {
            return Err(DriverError::from(tidb_terror::MysqlError::unknown("miss DB name for grant privilege")));
        }
        Err(DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(&[(&database).into(), "".into()]),
        ))
    }

    /// Resolves a DB/TABLE-scope `GRANT`/`REVOKE`'s database qualifier: the
    /// written name, or (Go's `getTargetSchemaName`) the session's current
    /// database when the statement wrote a bare `*`/table name.
    fn resolve_grant_database(
        &self,
        database: Option<&str>,
    ) -> Result<String, DriverError> {
        match database {
            Some(database) => Ok(database.to_owned()),
            None if !self.session_vars().current_db.is_empty() => {
                Ok(self.session_vars().current_db.clone())
            }
            None => Err(DriverError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            )),
        }
    }

    /// Go `getTargetSchemaName`: the database's name as its schema stores it,
    /// or the written name of a database that does not exist.
    fn get_target_schema_name(&self, database: String) -> Result<String, DriverError> {
        let stored = self.lock_catalog()?.schema_by_name(&database).map(|info| info.read().name.original().to_owned());
        Ok(stored.unwrap_or(database))
    }

    /// Resolves a TABLE-scope `GRANT`/`REVOKE` privilege list, splitting the
    /// privileges that carry a column list from those that do not.
    ///
    /// Go validates each element against the scope its column list selects:
    /// without one, `mysql.AllTablePrivs` (see [`Self::resolve_scoped_privs`]);
    /// with one, `mysql.AllColumnPrivs` -- `SELECT`, `INSERT`, `UPDATE`,
    /// `REFERENCES` and `ALL`/`USAGE` only. Everything else, `GRANT OPTION`
    /// included, is the captured `ErrWrongUsage`/1221 "Incorrect usage of
    /// COLUMN GRANT and NON-COLUMN PRIVILEGES". `ALL (col)` expands to all
    /// four; `USAGE (col)` contributes no privilege at all.
    fn resolve_table_scope_privs(
        &self,
        privileges: &[tidb_ast::GrantPrivilege],
    ) -> Result<TableScopePrivs, DriverError> {
        let mut result = TableScopePrivs::default();
        let without_columns: Vec<tidb_ast::GrantPrivilege> = privileges
            .iter()
            .filter(|privilege| privilege.columns.is_empty())
            .cloned()
            .collect();
        result.table = self.resolve_scoped_privs(&without_columns, ScopeKind::Table)?;
        for privilege in privileges {
            if privilege.columns.is_empty() {
                continue;
            }
            let mask = match privilege.name.as_str() {
                "ALL" => tidb_privilege::all_column_privs_mask(),
                "USAGE" => 0,
                _ => {
                    let priv_ = tidb_privilege::privilege_from_grant_name(&privilege.name)
                        .filter(|priv_| priv_.is_valid_at_column_scope())
                        .ok_or(DriverError::from(
                            tidb_exeerrors::ERR_WRONG_USAGE
                                .gen_with_stack_by_args(&[
                                    "COLUMN GRANT".into(),
                                    "NON-COLUMN PRIVILEGES".into(),
                                ]),
                        ))?;
                    priv_.bit()
                }
            };
            for path in &privilege.columns {
                let column = path.last().expect("a column name has a part").as_str();
                match result
                    .columns
                    .iter_mut()
                    .find(|(named, _)| named.go_equal_fold(column))
                {
                    Some((_, existing)) => *existing |= mask,
                    None => result.columns.push((column.to_owned(), mask)),
                }
            }
        }
        Ok(result)
    }

    /// Resolves each written column name against the table, returning the
    /// table's own spelling of it (Go's `table.FindCol`, which matches on the
    /// lowercased name -- captured: `GRANT SELECT (A)` prints back as
    /// `SELECT(a)`). A name the table does not have is Go's plain
    /// `Unknown column: <name>`.
    fn resolve_grant_columns(
        &self,
        database: &str,
        table: &str,
        columns: &[(String, u64)],
    ) -> Result<Vec<(String, u64)>, DriverError> {
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let catalog = self.lock_catalog()?;
        // Go `getTargetSchemaAndTable`.
        let names = catalog
            .table_in(database, table)
            .map(crate::TableEntry::column_names)
            .ok_or_else(|| {
                DriverError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                        .gen_with_stack_by_args(&[database.into(), table.into()]),
                )
            })?;
        columns
            .iter()
            .map(|(column, mask)| {
                names
                    .iter()
                    .find(|name| name.go_equal_fold(column))
                    .map(|name| (name.clone(), *mask))
                    .ok_or_else(|| {
                        DriverError::from(tidb_terror::MysqlError::unknown(format!(
                            "Unknown column: {}",
                            column.clone()
                        )))
                    })
            })
            .collect()
    }

    /// Resolves a `GRANT`/`REVOKE` privilege list at DB or TABLE scope,
    /// validating that every privilege is one Go's `mysql.AllDBPrivs`/
    /// `mysql.AllTablePrivs` allows there. `ALL [PRIVILEGES]` expands to
    /// every privilege valid at that scope. A global-only privilege at DB
    /// scope is refused with the captured `ErrWrongUsage`/1221; any
    /// privilege outside the TABLE-scope set is refused with the captured
    /// `ErrIllegalGrantForTable`/1144 (Go checks the TABLE-scope validity
    /// before the table-existence check, so this runs first here too).
    fn resolve_scoped_privs(
        &self,
        privileges: &[tidb_ast::GrantPrivilege],
        scope: ScopeKind,
    ) -> Result<Vec<tidb_mysql::PrivilegeType>, DriverError> {
        let all_scoped: &[tidb_mysql::PrivilegeType] = match scope {
            ScopeKind::Database => tidb_mysql::ALL_DB_PRIVS,
            ScopeKind::Table => tidb_mysql::ALL_TABLE_PRIVS,
        };
        let mut result = Vec::new();
        for privilege in privileges {
            if privilege.name == "ALL" {
                result.extend_from_slice(all_scoped);
                continue;
            }
            // A column list outside TABLE scope: Go's grantDBLevel /
            // grantGlobalLevel and the REVOKE arms grant or revoke the plain
            // privilege; GRANT first fails `checkAndInitColumnPriv`
            // (`grant_column_list_outside_table_scope`).
            // A DYNAMIC privilege is refused for being at the wrong LEVEL
            // before anything asks whether it is registered, so an
            // unregistered name outside `*.*` reports 3619 and not 3929
            // (Go: `grantDynamicPriv`'s level check precedes its registry
            // check; `REVOKE`'s `checkDynamicPrivilegeUsage` runs even
            // earlier).
            if !privilege.dynamic && privilege.name == "USAGE" {
                // Go grantLevelPriv: no privilege bit, but REQUIRE still
                // updates the account through grantGlobalPriv.
                continue;
            }
            if privilege.dynamic {
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_ILLEGAL_PRIVILEGE_LEVEL
                        .gen_with_stack_by_args(&[privilege.name.clone().into()]),
                ));
            }
            let Some(priv_) = tidb_privilege::privilege_from_grant_name(&privilege.name) else {
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_DYNAMIC_PRIVILEGE_NOT_REGISTERED
                        .gen_with_stack_by_args(&[privilege.name.clone().into()]),
                ));
            };
            let valid = match scope {
                ScopeKind::Database => priv_.is_valid_at_db_scope(),
                ScopeKind::Table => priv_.is_valid_at_table_scope(),
            };
            if !valid {
                return Err(match scope {
                    ScopeKind::Database => DriverError::from(
                        tidb_exeerrors::ERR_WRONG_USAGE
                            .gen_with_stack_by_args(&[
                                "DB GRANT".into(),
                                "GLOBAL PRIVILEGES".into(),
                            ]),
                    ),
                    ScopeKind::Table => DriverError::from(
                        tidb_exeerrors::ERR_ILLEGAL_GRANT_FOR_TABLE
                            .gen_with_stack_by_args(&[]),
                    ),
                });
            }
            result.push(priv_);
        }
        Ok(result)
    }

    /// Resolves a `GRANT`/`REVOKE` privilege list to the bitmask this tier's
    /// registry stores. `ALL [PRIVILEGES]` expands to every modeled global
    /// privilege (Go: `mysql.AllGlobalPrivs`, minus the roles/GRANT OPTION
    /// this tier does not model). A name that is not one of the standard
    /// privileges this tier recognizes is refused with the same error Go
    /// raises for an unregistered dynamic privilege (captured: 3929),
    /// because `tidb-parser` accepts any bare identifier there through its
    /// `ExtendedPriv`/dynamic-privilege grammar branch.
    /// Splits a GLOBAL-scope privilege list into the static bitmask and the
    /// DYNAMIC privilege names, which live in different tables
    /// (`mysql.user.Priv` vs `mysql.global_grants`) and so are applied
    /// separately.
    ///
    /// `ALL [PRIVILEGES]` expands to the static mask only: Go's `GRANT ALL`
    /// never confers a dynamic privilege. (`REVOKE ALL` DOES clear them, but
    /// through its own unqualified delete rather than through this list --
    /// see [`tidb_privilege::PrivilegeRegistry::revoke_all_dynamic`].)
    ///
    /// `reject_unregistered` distinguishes the two consumers: `GRANT` fails
    /// with `ErrDynamicPrivilegeNotRegistered`/3929 on an unknown name,
    /// while `REVOKE` only WARNS with the same error and proceeds, so it
    /// asks for the names unfiltered and warns itself.
    fn split_global_privs(
        &self,
        privileges: &[tidb_ast::GrantPrivilege],
        reject_unregistered: bool,
    ) -> Result<(u64, Vec<String>), DriverError> {
        let mut mask = 0u64;
        let mut dynamic = Vec::new();
        for privilege in privileges {
            if privilege.name == "ALL" {
                // Go composeGlobalPrivUpdate expands mysql.AllGlobalPrivs,
                // including the static CREATE ROLE and DROP ROLE columns.
                mask |= tidb_privilege::all_privs_mask();
                continue;
            }
            // A column list outside TABLE scope: Go's grantDBLevel /
            // grantGlobalLevel and the REVOKE arms grant or revoke the plain
            // privilege; GRANT first fails `checkAndInitColumnPriv`
            // (`grant_column_list_outside_table_scope`).
            if privilege.dynamic {
                if reject_unregistered && !tidb_privilege::is_dynamic_privilege(&privilege.name) {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_DYNAMIC_PRIVILEGE_NOT_REGISTERED
                            .gen_with_stack_by_args(&[privilege.name.clone().into()]),
                    ));
                }
                dynamic.push(tidb_hack::go_to_upper(&privilege.name));
                continue;
            }
            if privilege.name == "USAGE" {
                continue;
            }
            match tidb_privilege::privilege_from_grant_name(&privilege.name) {
                Some(priv_) => mask |= priv_.bit(),
                None => {
                    return Err(DriverError::from(
                        tidb_exeerrors::ERR_DYNAMIC_PRIVILEGE_NOT_REGISTERED
                            .gen_with_stack_by_args(&[privilege.name.clone().into()]),
                    ));
                }
            }
        }
        Ok((mask, dynamic))
    }

    /// `SHOW GRANTS [FOR <account> [USING <role>...]]`.
    ///
    /// Which roles' privileges are folded in depends on the form (Go passes
    /// exactly one role list to `showGrants`): the bare form and
    /// `FOR CURRENT_USER` use the session's ACTIVE roles, `USING` names the
    /// roles explicitly, and `SHOW GRANTS FOR <someone else>` folds in
    /// nothing (captured: root's `SHOW GRANTS FOR 'u1'@'%'` omits the
    /// database line that u1's own `SHOW GRANTS` shows through its active
    /// role).
    fn show_grants_rows(
        &mut self,
        show_user: Option<&tidb_ast::UserSpec>,
        show_roles: &[tidb_ast::RoleIdentity],
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        let is_own = match show_user {
            None => true,
            Some(spec) => {
                spec.current_user
                    || self
                        .current_identity()
                        .is_some_and(|(user, host)| spec.user == user && spec.host == host)
            }
        };
        let (user, host) = match show_user {
            None => {
                let Some((user, host)) = self.current_identity() else {
                    return Err(DriverError::unsupported(
                        "SHOW GRANTS requires an authenticated session",
                    ));
                };
                (user.to_owned(), host.to_owned())
            }
            Some(spec) if spec.current_user => {
                let Some((user, host)) = self.current_identity() else {
                    return Err(DriverError::unsupported(
                        "SHOW GRANTS requires an authenticated session",
                    ));
                };
                (user.to_owned(), host.to_owned())
            }
            Some(spec) => (spec.user.clone(), spec.host.clone()),
        };
        if self.privilege_checks_bypassed() {
            // Go validates every explicit USING role through `FindEdge`
            // before calling the SkipWithGrant-aware `ShowGrants`. The
            // former deliberately returns false in bypass mode, so USING
            // reports 3530 while the role-less form reaches the fixed 1141.
            if let Some(spec) = show_roles.first() {
                let role_host = if spec.host.is_empty() {
                    "%".to_owned()
                } else {
                    spec.host.clone()
                };
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_ROLE_NOT_GRANTED
                        .gen_with_stack_by_args(&[
                            format!("`{}`@`{}`", spec.role, role_host).into(),
                            format!("{}@{}", user, host).into(),
                        ]),
                ));
            }
            return Err(DriverError::from(
                tidb_privilege::privileges_errors::ERR_NONEXISTING_GRANT
                    .fast_gen_by_args(&["root".into(), "%".into()]),
            ));
        }
        // Go `executor/show.go`'s `fetchShowGrants` (around line 2018):
        // reading ANOTHER account's grants needs `SELECT` on the whole
        // `mysql` schema, because that is what reading the grant tables
        // would need. Without it, one statement enumerates every account's
        // privileges.
        if !is_own
            && !self.has_scoped_privilege(
                tidb_mysql::consts::SystemDB,
                "",
                tidb_mysql::SelectPriv,
            )
        {
            let (caller, caller_host) = self.own_account()?;
            return Err(DriverError::from(
                tidb_plannererrors::ERR_DBACCESS_DENIED.gen_with_stack_by_args(&[
                    caller.into(),
                    caller_host.into(),
                    (tidb_mysql::consts::SystemDB.to_owned()).into(),
                ]),
            ));
        }
        let Some(registry) = self.privilege_registry().cloned() else {
            return Err(DriverError::unsupported(
                "SHOW GRANTS requires a server front end with a privilege registry",
            ));
        };
        // Go `UserPrivileges.ShowGrants`: `ensureActiveUser(ctx, u)`.
        registry.ensure_active_user(&user).map_err(DriverError::unsupported)?;
        // Go `fetchShowGrants` merges the session's active roles only for a
        // bare SHOW GRANTS or FOR CURRENT_USER(); naming the account -- even
        // one's own -- shows its own grants.
        let names_current_user = show_user.is_none_or(|spec| spec.current_user);
        let roles = if show_roles.is_empty() {
            if names_current_user {
                self.session_vars().active_roles.to_vec()
            } else {
                Vec::new()
            }
        } else {
            // `USING` names roles through the account grammar, so the same
            // omitted-host default applies.
            show_roles
                .iter()
                .map(|spec| {
                    let host = if spec.host.is_empty() {
                        "%".to_owned()
                    } else {
                        spec.host.clone()
                    };
                    (spec.role.clone(), host)
                })
                .collect()
        };
        // Go `fetchShowGrants`: every role the output merges -- the USING
        // list, or the session's active roles -- must be granted to the
        // account (`FindEdge`).
        let account = (user.clone(), host.clone());
        for role in &roles {
            if !registry.find_role(&account, role) {
                return Err(DriverError::from(
                    tidb_exeerrors::ERR_ROLE_NOT_GRANTED
                        .gen_with_stack_by_args(&[
                            format!("`{}`@`{}`", role.0.clone(), role.1.clone()).into(),
                            format!("{}@{}", user, host).into(),
                        ]),
                ));
            }
        }
        let Some(lines) =
            registry.show_grants(&user, &host, &roles, self.session_vars().sql_mode())
        else {
            return Err(DriverError::from(
                tidb_privilege::privileges_errors::ERR_NONEXISTING_GRANT
                    .fast_gen_by_args(&[user.into(), host.into()]),
            ));
        };
        // Go `fetchShowGrants`: one row per GLOBAL/DB/TABLE-scope line, in
        // that order (`registry.show_grants`'s captured ordering), under the
        // `Grants for <User>` column `buildShowSchema` names.
        Ok(lines
            .split('\n')
            .map(|line| vec![Datum::Bytes(line.as_bytes().to_vec())])
            .collect())
    }
}

impl<S: super::account_tables::AccountSession > AccountExec for S {}
