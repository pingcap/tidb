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

//! The `mysql.*` privilege-table writes of Go's account executors
//! (`pkg/executor/simple.go`'s user arms, `grant.go`, `revoke.go`): the
//! internal SQL each one runs on its system session, as builders over the
//! session primitives [`AccountSession`] names.

use tidb_datatype::Datum;
use tidb_hack::GoToLower;
use tidb_privilege::PrivilegeTypeExt;
use tidb_hack::go_to_lower;

use super::account::{PasswordOrLockOptionsInfo, NOT_SPECIFIED};
use crate::DriverError;

/// What an account executor reaches through its session: Go
/// `sessionctx.Context` plus the system session's `sqlExecutor`.
pub trait AccountSession: crate::stmt_ctx_build::ResetContextOfStmt {
    /// Whether the `mysql` privilege tables exist to write (a session whose
    /// catalog was never bootstrapped skips the rows).
    fn user_table_present(&mut self) -> bool;
    /// Runs one internal write against the `mysql` schema.
    fn run_user_table_write(&mut self, sql: &str) -> Result<(), DriverError>;
    /// [`Self::run_user_table_write`] under the statement's own ctx, which
    /// Go's `revokeTablePriv` and `revokeColumnPriv` pass on.
    fn run_user_table_write_on_statement_ctx(&mut self, sql: &str) -> Result<(), DriverError>;
    /// Runs one internal read against the `mysql` schema.
    fn user_table_rows(&mut self, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError>;
    /// The authenticated `(user, host)` the session runs as.
    fn current_identity(&self) -> Option<(&str, &str)>;
    /// The privilege cache the statement reads (Go `MySQLPrivilege`), when
    /// the session has one.
    fn privilege_registry(&self) -> Option<&tidb_privilege::PrivilegeRegistry>;
    /// Whether the statement runs on the system session Go's executor takes
    /// (`GetSysSession`), inside its own transaction.
    fn in_account_statement(&self) -> bool;
    /// Go `RequestVerification` at a scope (`""` for the global one).
    fn has_scoped_privilege(
        &self,
        database: &str,
        table: &str,
        global_priv: tidb_mysql::PrivilegeType,
    ) -> bool;
    /// Go `RequestDynamicVerification`.
    fn has_dynamic_privilege(&self, name: &str, with_grant: bool) -> bool;
    /// Whether another account holds a dynamic privilege.
    fn target_has_dynamic_privilege(&self, user: &str, host: &str, name: &str) -> bool;
    /// Go `ExecRestrictedSQL`.
    fn exec_restricted_sql(&mut self, source: &str, sql: &str) -> Result<Vec<Vec<Datum>>, DriverError>;
    /// The statement's infoschema.
    fn lock_catalog(&self) -> Result<tidb_goruntime::sync::MutexGuard<'_, crate::SessionExtendedInfoSchema>, DriverError>;
    /// The `RESOURCE_GROUP` user attribute after Go's resource-group checks.
    fn user_resource_group_attribute(&self, name: &str, is_role: bool) -> Result<String, DriverError>;
    /// Go `domain.GetDomain(e.Ctx()).NotifyUpdatePrivilege(users)` at the
    /// end of an account executor: the users whose privilege rows it
    /// changed, reloaded once its writes commit.
    fn notify_update_privilege(&mut self, users: Vec<String>) -> Result<(), DriverError>;
}

/// Renders one SQL string literal under the default (backslash-escaping)
/// SQL mode, for values interpolated into the internal DML below -- the role
/// Go's `sqlescape` `%?` placeholder plays.
pub fn sql_str(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for ch in value.chars() {
        match ch {
            '\'' => out.push_str("''"),
            '\\' => out.push_str("\\\\"),
            _ => out.push(ch),
        }
    }
    out.push('\'');
    out
}

/// Which statement writes an account's `mysql.global_priv` row: Go's GRANT,
/// CREATE USER and ALTER USER each use their own statement form.
pub enum GlobalPrivWrite {
    /// `GRANT`.
    Grant,
    /// `CREATE USER`.
    CreateUser,
    /// `ALTER USER`.
    AlterUser,
}

/// Go `json.Marshal(&privileges.GlobalPrivValue{...})`: the policy's fields
/// compact and in the struct's order (`ssl_type`, `ssl_cipher`,
/// `x509_issuer`, `x509_subject`, `san`), each omitted when empty.
fn go_global_priv_json(json: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    let mut fields = Vec::new();
    for key in [
        "ssl_type",
        "ssl_cipher",
        "x509_issuer",
        "x509_subject",
        "san",
    ] {
        match value.get(key) {
            Some(serde_json::Value::Number(number)) if number.as_i64() != Some(0) => {
                fields.push(format!("\"{key}\":{number}"));
            }
            Some(serde_json::Value::String(text)) if !text.is_empty() => {
                fields.push(format!("\"{key}\":{}", tidb_goruntime::go_json_literal(text)));
            }
            _ => {}
        }
    }
    format!("{{{}}}", fields.join(","))
}

/// Go `SetFromString`.
fn set_from_string(value: &str) -> Vec<String> {
    if value.is_empty() {
        return Vec::new();
    }
    value.split(',').map(str::to_owned).collect()
}

/// Go `addToSet`.
fn add_to_set(set: &mut Vec<String>, value: &str) {
    if !set.iter().any(|existing| existing == value) {
        set.push(value.to_owned());
    }
}

/// Go `deleteFromSet`.
fn delete_from_set(set: &mut Vec<String>, value: &str) {
    if let Some(position) = set.iter().position(|existing| existing == value) {
        set.remove(position);
    }
}

/// A privilege-table cell as text (Go `Row.GetString`, "" for NULL).
pub fn datum_text(value: &Datum) -> String {
    if value.is_null() {
        return String::new();
    }
    value
        .to_bytes()
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default()
}

/// Go `alterUserPasswordLocking`.
#[allow(missing_docs)]
#[derive(Debug, Default)]
pub struct AlterUserPasswordLocking {
    pub failed_login_attempts: i64,
    pub password_lock_time: i64,
    pub failed_login_attempts_not_found: bool,
    pub password_lock_time_change_not_found: bool,
    pub contains_no_others: bool,
}

/// Go `alterUserFailedLoginJSON`.
pub fn alter_user_failed_login_json(info: &AlterUserPasswordLocking, lock_account: &str) -> String {
    // alterUserPasswordLocking is the user's actual configuration.
    let mut password_locking_array = Vec::new();
    if info.failed_login_attempts != 0 || info.password_lock_time != 0 {
        if lock_account == "N" {
            password_locking_array.push(format!("\"auto_account_locked\": \"{lock_account}\""));
            password_locking_array.push(format!(
                "\"auto_locked_last_changed\": \"{}\"",
                tidb_privilege::account_policy::locking_epoch_text(chrono::Utc::now().timestamp())
            ));
            password_locking_array.push(format!("\"failed_login_count\": {}", 0));
        }
        password_locking_array.push(format!("\"failed_login_attempts\": {}", info.failed_login_attempts));
        password_locking_array.push(format!("\"password_lock_time_days\": {}", info.password_lock_time));
    }
    if password_locking_array.is_empty() {
        return String::new();
    }
    format!("\"Password_locking\": {{{}}}", password_locking_array.join(","))
}

/// Go `skipExactUsernameLookup`: a name that has the policy's format but
/// another keyspace's prefix is never this keyspace's account.
fn skip_exact_username_lookup(policy: &tidb_keyspace::UsernamePolicy, name: &str) -> bool {
    policy.validate_username(name).is_err() && policy.validate_username_format(name)
}

/// Go `userInfo`: an account and the password it is given.
pub struct UserInfo<'a> {
    pub(crate) host: &'a str,
    pub(crate) user: &'a str,
    pub(crate) pl_options: &'a PasswordOrLockOptionsInfo,
    /// The hash to store.
    pub(crate) pwd: &'a str,
    /// The password as written, empty when the statement gave a hash.
    pub(crate) auth_string: &'a str,
}

/// Go `passwordReuseInfo`.
pub struct PasswordReuseInfo {
    password_history: i64,
    password_reuse_interval: i64,
}

/// Go `getValidTime`: the boundary of the time a password stays forbidden,
/// in the process's local time.
fn get_valid_time(password_reuse: &PasswordReuseInfo) -> String {
    let now = chrono::Utc::now().timestamp();
    let before = (now - password_reuse.password_reuse_interval.saturating_mul(24 * 3600)).max(0);
    chrono::TimeZone::timestamp_opt(&chrono::Local, before, 0)
        .single()
        .map(|time| time.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default()
}

/// Go `checkPasswordsMatch`: true when no stored hash is of `old_pwd`.
fn check_passwords_match(rows: &[Vec<Datum>], old_pwd: &str, auth_plugin: &str) -> Result<bool, DriverError> {
    for row in rows.iter().filter(|row| !row[0].is_null()) {
        let pwd = datum_text(&row[0]);
        let auth_ok = tidb_parser::auth::check_hashing_password(pwd.as_bytes(), old_pwd, auth_plugin).map_err(|error| {
            let error = error.to_string();
            tidb_logutil::bg_logger().error("Failed to check caching_sha2_password", &[tidb_logutil::zap_error(&error)]);
            DriverError::Mysql(crate::MysqlError::unknown(error))
        })?;
        if auth_ok {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The privilege-table writes, over [`AccountSession`].
pub trait UserTableExec: AccountSession {
    /// Go `userExists`: the account's `mysql.user` row through restricted
    /// SQL (the committed tables).
    fn user_exists(&mut self, user: &str, host: &str) -> Result<bool, DriverError> {
        let rows = self.exec_restricted_sql(
            tidb_kv::INTERNAL_TXN_PRIVILEGE,
            &format!(
                "SELECT * FROM mysql.user WHERE User={} AND Host={};",
                sql_str(user),
                sql_str(&host.to_lowercase())
            ),
        )?;
        Ok(!rows.is_empty())
    }

    /// Go `userExistsInternal`: the account's plugin and authentication
    /// string from its row, locked in the statement's own transaction;
    /// `None` without a row.
    fn user_exists_internal(&mut self, user: &str, host: &str) -> Result<Option<(String, String)>, DriverError> {
        let rows = self.user_table_rows(&format!(
            "SELECT plugin, authentication_string FROM mysql.user WHERE User={} AND Host={} FOR UPDATE;",
            sql_str(user),
            sql_str(&host.to_lowercase())
        ))?;
        Ok(rows.first().map(|row| (datum_text(&row[0]), datum_text(&row[1]))))
    }

    /// Go `userExistsWithRetryVariants`: [`Self::user_exists`], which first
    /// looks for the name as the user-name policy spells it and rewrites
    /// `name` to that spelling when such an account exists.
    fn user_exists_with_retry_variants(&mut self, name: &mut String, host: &str) -> Result<bool, DriverError> {
        let policy = tidb_keyspace::get_username_policy();
        for variant in policy.get_username_variants(name) {
            if self.user_exists(&variant, host)? {
                *name = variant;
                return Ok(true);
            }
        }
        Ok(!skip_exact_username_lookup(&policy, name) && self.user_exists(name, host)?)
    }

    /// Go `userExistsInternalWithRetryVariants`: the same over
    /// [`Self::user_exists_internal`].
    fn user_exists_internal_with_retry_variants(
        &mut self,
        name: &mut String,
        host: &str,
    ) -> Result<Option<(String, String)>, DriverError> {
        let policy = tidb_keyspace::get_username_policy();
        for variant in policy.get_username_variants(name) {
            if let Some(row) = self.user_exists_internal(&variant, host)? {
                *name = variant;
                return Ok(Some(row));
            }
        }
        if skip_exact_username_lookup(&policy, name) {
            return Ok(None);
        }
        self.user_exists_internal(name, host)
    }

    /// Go `dbUserExists`: whether the account has a `mysql.db` row for `db`,
    /// read in the statement's own transaction.
    fn db_user_exists(&mut self, user: &str, host: &str, db: &str) -> Result<bool, DriverError> {
        let rows = self.user_table_rows(&format!(
            "SELECT * FROM mysql.db WHERE User={} AND Host={} AND DB={};",
            sql_str(user),
            sql_str(host),
            sql_str(db)
        ))?;
        Ok(!rows.is_empty())
    }

    /// Go `tableUserExists`: whether the account has a `mysql.tables_priv`
    /// row for the table, read in the statement's own transaction.
    fn table_user_exists(&mut self, user: &str, host: &str, db: &str, table: &str) -> Result<bool, DriverError> {
        let rows = self.user_table_rows(&format!(
            "SELECT * FROM mysql.tables_priv WHERE User={} AND Host={} AND DB={} AND Table_name={};",
            sql_str(user),
            sql_str(host),
            sql_str(db),
            sql_str(table)
        ))?;
        Ok(!rows.is_empty())
    }

    /// Go `isRole`: a locked account with an expired password.
    fn is_role_sql(&mut self, user: &str, host: &str) -> Result<bool, DriverError> {
        let rows = self.user_table_rows(&format!(
            "SELECT 1 FROM mysql.user WHERE User={} AND Host={} AND Account_locked=\"Y\" AND Password_expired=\"Y\";",
            sql_str(user),
            sql_str(&host.to_lowercase())
        ))?;
        Ok(!rows.is_empty())
    }

    /// Go `readPasswordLockingInfo`: the statement's locking options over
    /// the account's stored ones.
    fn read_password_locking_info(
        &mut self,
        user: &str,
        host: &str,
        pl_options: &PasswordOrLockOptionsInfo,
    ) -> Result<AlterUserPasswordLocking, DriverError> {
        let rows = self.user_table_rows(&format!(
            "SELECT JSON_UNQUOTE(JSON_EXTRACT(user_attributes, '$.Password_locking.failed_login_attempts')), \
             JSON_UNQUOTE(JSON_EXTRACT(user_attributes, '$.Password_locking.password_lock_time_days')), \
             JSON_LENGTH(JSON_REMOVE(user_attributes, '$.Password_locking')) FROM mysql.user WHERE User={} AND Host={};",
            sql_str(user),
            sql_str(&host.to_lowercase())
        ))?;
        let row = rows.first().cloned().unwrap_or_else(|| vec![Datum::Null; 3]);
        let parse = |datum: &Datum| -> Result<i64, DriverError> {
            datum_text(datum)
                .parse::<i64>()
                .map_err(|error| DriverError::Exec(crate::ExecError::internal(error.to_string())))
        };
        let mut info = AlterUserPasswordLocking::default();
        // Configuration priority is User Changes > User History
        if pl_options.failed_login_attempts_change {
            info.failed_login_attempts = pl_options.failed_login_attempts;
        } else if !row[0].is_null() {
            info.failed_login_attempts = parse(&row[0])?.clamp(0, i64::from(i16::MAX));
        } else {
            info.failed_login_attempts_not_found = true;
        }
        if pl_options.password_lock_time_change {
            info.password_lock_time = pl_options.password_lock_time;
        } else if !row[1].is_null() {
            info.password_lock_time = parse(&row[1])?.clamp(-1, i64::from(i16::MAX));
        } else {
            info.password_lock_time_change_not_found = true;
        }
        info.contains_no_others = match &row[2] {
            Datum::Null => true,
            Datum::Int(value) => *value == 0,
            Datum::UInt(value) => *value == 0,
            other => datum_text(other) == "0",
        };
        Ok(info)
    }

    /// Go `deletePasswordLockingAttribute`: removes a locking object no
    /// longer in use.
    fn delete_password_locking_attribute(
        &mut self,
        user: &str,
        host: &str,
        info: &AlterUserPasswordLocking,
    ) -> Result<(), DriverError> {
        // No password_locking information.
        if info.failed_login_attempts_not_found && info.password_lock_time_change_not_found {
            return Ok(());
        }
        // Password_locking information is still in used.
        if info.failed_login_attempts != 0 || info.password_lock_time != 0 {
            return Ok(());
        }
        let set = if info.contains_no_others {
            "UPDATE mysql.user SET user_attributes=NULL"
        } else {
            "UPDATE mysql.user SET user_attributes=JSON_REMOVE(user_attributes, '$.Password_locking') "
        };
        self.run_user_table_write(&format!("{set} WHERE Host={} and User={};", sql_str(host), sql_str(user)))
    }

    /// A global variable that holds a number (Go keeps these two in
    /// `vardef.PasswordHistory` and `vardef.PasswordReuseInterval`).
    fn global_int(&self, name: &str) -> Result<i64, DriverError> {
        self.session_vars()
            .get_global(name)
            .map_err(DriverError::from)?
            .parse::<i64>()
            .map_err(|error| DriverError::Exec(crate::ExecError::internal(format!("invalid {name}: {error}"))))
    }

    /// Go `getUserPasswordLimit`: the account's reuse rules, else the
    /// globals, the statement's own clauses over both.
    fn get_user_password_limit(
        &mut self,
        name: &str,
        host: &str,
        pl_options: &PasswordOrLockOptionsInfo,
    ) -> Result<PasswordReuseInfo, DriverError> {
        let mut res = PasswordReuseInfo { password_history: NOT_SPECIFIED, password_reuse_interval: NOT_SPECIFIED };
        // Query the specified user password reuse rules.
        for row in self.user_table_rows(&format!(
            "SELECT Password_reuse_history,Password_reuse_time FROM mysql.user WHERE User={} AND Host={};",
            sql_str(name),
            sql_str(&host.to_lowercase())
        ))? {
            res.password_history = match &row[0] {
                Datum::Null => self.global_int("password_history")?,
                value => datum_text(value).parse().unwrap_or(0),
            };
            res.password_reuse_interval = match &row[1] {
                Datum::Null => self.global_int("password_reuse_interval")?,
                value => datum_text(value).parse().unwrap_or(0),
            };
        }
        // If the user specifies a default, the global variable needs to be re-read.
        if pl_options.password_history_change {
            res.password_history = match pl_options.password_history {
                NOT_SPECIFIED => self.global_int("password_history")?,
                value => value,
            };
        }
        if pl_options.password_reuse_interval_change {
            res.password_reuse_interval = match pl_options.password_reuse_interval {
                NOT_SPECIFIED => self.global_int("password_reuse_interval")?,
                value => value,
            };
        }
        Ok(res)
    }

    /// Go `getUserPasswordNum`.
    fn get_user_password_num(&mut self, user_detail: &UserInfo<'_>) -> Result<i64, DriverError> {
        let (user, host) = (user_detail.user, user_detail.host.to_lowercase());
        let rows = self.user_table_rows(&format!(
            "SELECT count(*) FROM mysql.password_history WHERE User={} AND Host={};",
            sql_str(user),
            sql_str(&host)
        ))?;
        if rows.len() != 1 {
            return Err(DriverError::Exec(crate::ExecError::internal(format!(
                "`{user}`@`{host}` is not unique, please confirm the mysql.password_history table structure"
            ))));
        }
        Ok(datum_text(&rows[0][0]).parse().unwrap_or(0))
    }

    /// The `switch authPlugin` of Go's three history checks: a native
    /// password has one hash, so `count_sql` counts it; a salted one is
    /// checked against every stored hash `password_sql` reads.
    fn check_history(&mut self, user_detail: &UserInfo<'_>, auth_plugin: &str, count_sql: &str, password_sql: &str) -> Result<bool, DriverError> {
        match auth_plugin {
            tidb_mysql::consts::AuthNativePassword | "" => {
                let rows = self.user_table_rows(count_sql)?;
                Ok(rows.first().and_then(|row| row.first()).is_none_or(|count| datum_text(count) == "0"))
            }
            tidb_mysql::consts::AuthCachingSha2Password | tidb_mysql::consts::AuthTiDBSM3Password => {
                check_passwords_match(&self.user_table_rows(password_sql)?, user_detail.auth_string, auth_plugin)
            }
            _ => Err(DriverError::from(
                tidb_exeerrors::ERR_PLUGIN_IS_NOT_LOADED.gen_with_stack_by_args(&[auth_plugin.to_owned().into()]),
            )),
        }
    }

    /// Go `fullRecordCheck`: no stored password at all may be used again.
    fn full_record_check(&mut self, user_detail: &UserInfo<'_>, auth_plugin: &str) -> Result<bool, DriverError> {
        let (user, host) = (sql_str(user_detail.user), sql_str(&user_detail.host.to_lowercase()));
        let pwd = sql_str(user_detail.pwd);
        self.check_history(
            user_detail,
            auth_plugin,
            &format!("SELECT count(*) FROM mysql.password_history WHERE User= {user} AND Host= {host} AND Password = {pwd};"),
            &format!("SELECT Password FROM mysql.password_history WHERE User= {user} AND Host= {host} ;"),
        )
    }

    /// Go `checkPasswordHistoryRule`: exceeded the maximum number of saved
    /// items, only check the ones within the limit.
    fn check_password_history_rule(
        &mut self,
        user_detail: &UserInfo<'_>,
        password_reuse: &PasswordReuseInfo,
        auth_plugin: &str,
    ) -> Result<bool, DriverError> {
        let (user, host) = (sql_str(user_detail.user), sql_str(&user_detail.host.to_lowercase()));
        let pwd = sql_str(user_detail.pwd);
        let check_rows = format!(
            "SELECT Password FROM mysql.password_history WHERE User={user} AND Host={host} ORDER BY Password_timestamp DESC LIMIT {}",
            password_reuse.password_history
        );
        self.check_history(
            user_detail,
            auth_plugin,
            &format!("SELECT count(*) FROM ({check_rows} ) as t where t.Password = {pwd} "),
            &check_rows,
        )
    }

    /// Go `checkPasswordTimeRule`.
    fn check_password_time_rule(
        &mut self,
        user_detail: &UserInfo<'_>,
        password_reuse: &PasswordReuseInfo,
        auth_plugin: &str,
    ) -> Result<bool, DriverError> {
        let (user, host) = (sql_str(user_detail.user), sql_str(&user_detail.host.to_lowercase()));
        let (pwd, before_date) = (sql_str(user_detail.pwd), sql_str(&get_valid_time(password_reuse)));
        self.check_history(
            user_detail,
            auth_plugin,
            &format!("SELECT count(*) FROM mysql.password_history WHERE User={user} AND Host={host} AND Password = {pwd} AND Password_timestamp >= {before_date};"),
            &format!("SELECT Password FROM mysql.password_history WHERE User={user} AND Host={host} AND Password_timestamp >= {before_date};"),
        )
    }

    /// Go `passwordVerification`: whether the password may be used, and the
    /// maximum number of records that can be deleted.
    fn password_verification(
        &mut self,
        user_detail: &UserInfo<'_>,
        password_reuse: &PasswordReuseInfo,
        auth_plugin: &str,
    ) -> Result<(bool, i64), DriverError> {
        let password_num = self.get_user_password_num(user_detail)?;
        let can_delete_num = (password_num - password_reuse.password_history + 1).max(0);
        if password_reuse.password_history <= 0 && password_reuse.password_reuse_interval <= 0 {
            return Ok((true, can_delete_num));
        }
        // The maximum number of saves has not been exceeded.
        // There are too many retention days, and it is impossible to time out in one's lifetime.
        if password_num <= password_reuse.password_history || password_reuse.password_reuse_interval > i64::from(i32::MAX) {
            return Ok((self.full_record_check(user_detail, auth_plugin)?, can_delete_num));
        }
        if password_reuse.password_history > 0
            && !self.check_password_history_rule(user_detail, password_reuse, auth_plugin)?
        {
            return Ok((false, 0));
        }
        if password_reuse.password_reuse_interval > 0
            && !self.check_password_time_rule(user_detail, password_reuse, auth_plugin)?
        {
            return Ok((false, 0));
        }
        Ok((true, can_delete_num))
    }

    /// Go `deleteHistoricalData`.
    fn delete_historical_data(
        &mut self,
        user_detail: &UserInfo<'_>,
        max_del_rows: i64,
        password_reuse: &PasswordReuseInfo,
    ) -> Result<(), DriverError> {
        // never times out or no row need delete.
        if password_reuse.password_reuse_interval > i64::from(i32::MAX) || max_del_rows == 0 {
            return Ok(());
        }
        let timed_out = if password_reuse.password_reuse_interval == 0 {
            // no prohibition time.
            String::new()
        } else {
            // Deletion must satisfy 1. Exceed the prohibition time 2. Exceed the maximum number of saved records.
            format!("AND Password_timestamp < {} ", sql_str(&get_valid_time(password_reuse)))
        };
        self.run_user_table_write(&format!(
            "DELETE from mysql.password_history WHERE User= {} AND Host= {} {timed_out}order by Password_timestamp ASC LIMIT {max_del_rows}",
            sql_str(user_detail.user),
            sql_str(&user_detail.host.to_lowercase())
        ))
    }

    /// Go `addHistoricalData`.
    fn add_historical_data(&mut self, user_detail: &UserInfo<'_>, password_reuse: &PasswordReuseInfo) -> Result<(), DriverError> {
        if password_reuse.password_history <= 0 && password_reuse.password_reuse_interval <= 0 {
            return Ok(());
        }
        self.run_user_table_write(&format!(
            "INSERT INTO mysql.password_history (Host, User, Password) VALUES ({}, {}, {}) ",
            sql_str(&user_detail.host.to_lowercase()),
            sql_str(user_detail.user),
            sql_str(user_detail.pwd)
        ))
    }

    /// Go `checkPasswordReusePolicy`: refuses a password the account's reuse
    /// policy forbids (3638) and records it in `mysql.password_history`.
    fn check_password_reuse_policy(&mut self, user_detail: &UserInfo<'_>, auth_plugin: &str) -> Result<(), DriverError> {
        if auth_plugin.eq_ignore_ascii_case(tidb_mysql::consts::AuthTiDBAuthToken)
            || auth_plugin.eq_ignore_ascii_case(tidb_mysql::consts::AuthLDAPSASL)
            || auth_plugin.eq_ignore_ascii_case(tidb_mysql::consts::AuthLDAPSimple)
        {
            // AuthTiDBAuthToken is the token login method on the cloud,
            // and the Password Reuse Policy does not take effect.
            return Ok(());
        }
        // Skip password reuse checks for extension auth plugins
        if tidb_privilege::extension_auth_plugin(auth_plugin).is_some() {
            return Ok(());
        }
        // read password reuse info from mysql.user and global variables.
        let passwd_reuse_info = self.get_user_password_limit(user_detail.user, user_detail.host, user_detail.pl_options)?;
        // check whether password can be used.
        let (res, max_del_num) = self.password_verification(user_detail, &passwd_reuse_info, auth_plugin)?;
        if !res {
            return Err(DriverError::from(
                tidb_exeerrors::ERR_EXISTS_IN_HISTORY_PASSWORD
                    .gen_with_stack_by_args(&[user_detail.user.to_owned().into(), user_detail.host.to_owned().into()]),
            ));
        }
        self.delete_historical_data(user_detail, max_del_num, &passwd_reuse_info)?;
        // insert password history.
        self.add_historical_data(user_detail, &passwd_reuse_info)
    }

    /// Deletes the account's `mysql.password_history` rows.
    fn mirror_delete_password_history(
        &mut self,
        user: &str,
        host: &str,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        self.run_user_table_write(&format!(
            "DELETE FROM mysql.password_history WHERE User={} AND Host={}",
            sql_str(user),
            sql_str(host)
        ))
    }

    /// Mirrors one freshly created account into `mysql.user` -- Go
    /// `executeCreateUser`'s `INSERT INTO mysql.user (Host, User,
    /// authentication_string, plugin, user_attributes, Account_locked,
    /// Token_issuer, Password_expired, Password_lifetime,
    /// Max_user_connections, Password_reuse_time, Password_reuse_history)`,
    /// with the columns this tier's `CREATE USER` can actually produce.
    /// Columns Go omits take their `CreateUserTable` defaults, including
    /// `Password_last_changed`'s `CURRENT_TIMESTAMP()`.
    ///
    /// `user_attributes_json` is Go's `userAttributesStr` -- `{}` for a
    /// statement with no COMMENT/ATTRIBUTE clause, which is why a plain
    /// account reads back `{}` rather than NULL (captured in
    /// `privilege/privileges`: `SELECT User_attributes ...` prints `{}`),
    /// while the BOOTSTRAP root row is NULL (`doDMLWorks` writes `null`).
    #[allow(clippy::too_many_arguments)]
    fn mirror_create_user_row(
        &mut self,
        user: &str,
        host: &str,
        auth_string: &str,
        plugin: &str,
        user_attributes_json: &str,
        account_locked: bool,
        password_expired: bool,
        password_lifetime: Option<i64>,
        max_user_connections: i64,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let lifetime = match password_lifetime {
            // Go's `plOptions.passwordLifetime` starts nil for CREATE USER,
            // and PASSWORD EXPIRE NEVER / INTERVAL n DAY store 0 / n.
            None => "null".to_owned(),
            Some(days) => days.to_string(),
        };
        let sql = format!(
            "INSERT INTO mysql.user (Host, User, authentication_string, plugin, \
             user_attributes, Account_locked, Token_issuer, Password_expired, \
             Password_lifetime, Max_user_connections, Password_reuse_time, \
             Password_reuse_history) VALUES ({host}, {user}, {auth}, {plugin}, {attrs}, \
             {locked}, '', {expired}, {lifetime}, {max_user_connections}, null, null)",
            // Go lowercases the stored Host (`hostName :=
            // strings.ToLower(spec.User.Hostname)`).
            host = sql_str(&go_to_lower(host)),
            user = sql_str(user),
            auth = sql_str(auth_string),
            plugin = sql_str(plugin),
            attrs = sql_str(user_attributes_json),
            locked = if account_locked { "'Y'" } else { "'N'" },
            expired = if password_expired { "'Y'" } else { "'N'" },
        );
        self.run_user_table_write(&sql)
    }

    /// Mirrors the account GRANT creates without `NO_AUTO_CREATE_USER` --
    /// Go `GrantExec.Next`'s `INSERT INTO mysql.user (Host, User,
    /// authentication_string, plugin)`, every other column at its default
    /// and the host stored as written.
    fn mirror_grant_created_user_row(
        &mut self,
        user: &str,
        host: &str,
        auth_string: &str,
        plugin: &str,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let sql = format!(
            "INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ({}, {}, {}, {})",
            sql_str(host),
            sql_str(user),
            sql_str(auth_string),
            sql_str(plugin),
        );
        self.run_user_table_write(&sql)
    }

    /// Mirrors `DROP USER`'s row removal -- Go `executeDropUser`'s
    /// `DELETE FROM mysql.user WHERE Host = %? and User = %?`.
    fn mirror_drop_user_row(
        &mut self,
        user: &str,
        host: &str,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let sql = format!(
            "DELETE FROM mysql.user WHERE Host = {} and User = {}",
            sql_str(&go_to_lower(host)),
            sql_str(user),
        );
        self.run_user_table_write(&sql)
    }

    /// Go `executeRenameUser`'s `renameUserHostInSystemTable` calls: the
    /// account's rows of every privilege table take its new name, hosts
    /// lowercased on both sides, and -- as in Go -- `mysql.columns_priv` left
    /// alone. The error is the name Go gives the table that failed.
    fn rename_user_in_system_tables(&mut self, old: (&str, &str), new: (&str, &str)) -> Result<(), &'static str> {
        if !self.user_table_present() {
            return Ok(());
        }
        let (old_user, old_host) = (sql_str(old.0), sql_str(&old.1.go_to_lower()));
        let (new_user, new_host) = (sql_str(new.0), sql_str(&new.1.go_to_lower()));
        for (table, user_column, host_column, failed) in [
            ("user", "User", "Host", "user"),
            ("global_priv", "User", "Host", "global_priv"),
            ("db", "User", "Host", "db"),
            ("tables_priv", "User", "Host", "tables_priv"),
            ("role_edges", "TO_USER", "TO_HOST", "role_edges (to)"),
            ("role_edges", "FROM_USER", "FROM_HOST", "role_edges (from)"),
            ("default_roles", "DEFAULT_ROLE_USER", "DEFAULT_ROLE_HOST", "default_roles (default role user)"),
            ("default_roles", "USER", "HOST", "default_roles"),
            ("password_history", "USER", "HOST", "password_history"),
            ("global_grants", "User", "Host", "mysql.global_grants"),
        ] {
            self.run_user_table_write(&format!(
                "UPDATE mysql.{table} SET {user_column} = {new_user}, {host_column} = {new_host} \
                 WHERE {user_column} = {old_user} and {host_column} = {old_host};"
            ))
            .map_err(|_| failed)?;
        }
        Ok(())
    }

    /// Mirrors a GLOBAL `GRANT`/`REVOKE`'s static-privilege bits into the
    /// account's `mysql.user` privilege columns -- Go `grant.go`
    /// `composeGlobalPrivUpdate` (`%n='Y'` per named privilege, every
    /// `AllGlobalPrivs` column for `ALL`) and `revoke.go`'s `'N'` twin. The
    /// caller passes the same mask it handed the registry, so `WITH GRANT
    /// OPTION`'s `Grant_priv` rides in the mask exactly as it does there.
    fn mirror_global_priv_columns(
        &mut self,
        user: &str,
        host: &str,
        mask: u64,
        grant: bool,
    ) -> Result<(), DriverError> {
        if mask == 0 || !self.user_table_present() {
            return Ok(());
        }
        let value = if grant { "'Y'" } else { "'N'" };
        let mut assignments = Vec::new();
        for priv_ in tidb_mysql::ALL_GLOBAL_PRIVS
            .iter()
            .chain(std::iter::once(&tidb_mysql::GrantPriv))
        {
            if mask & priv_.bit() != 0 {
                assignments.push(format!("{}={value}", priv_.user_table_column()));
            }
        }
        let sql = format!(
            "UPDATE mysql.user SET {} WHERE Host={} AND User={}",
            assignments.join(","),
            sql_str(host),
            sql_str(user),
        );
        self.run_user_table_write(&sql)
    }

    /// Go `ctx.GetSessionVars().User.String()`: the Grantor Go records.
    fn grantor(&self) -> String {
        self.current_identity()
            .map_or_else(String::new, |(user, host)| format!("{user}@{host}"))
    }

    /// Go `grant.go` `checkAndInitDBPriv` + `grantDBLevel` and `revoke.go`
    /// `revokeDBPriv`: the bits in `mask` on the account's `mysql.db` row set
    /// to `'Y'` (the row inserted first when absent) or `'N'` (the row deleted
    /// once every DB privilege and `Grant_priv` is `'N'`).
    fn mirror_db_privs(
        &mut self,
        user: &str,
        host: &str,
        db: &str,
        mask: u64,
        grant: bool,
    ) -> Result<(), DriverError> {
        // Go's `revokePriv` returns before `revokeDBPriv` for USAGE.
        if !self.user_table_present() || (!grant && mask == 0) {
            return Ok(());
        }
        let key = format!(
            "User={} AND Host={} AND DB={}",
            sql_str(user),
            sql_str(host),
            sql_str(db)
        );
        let scope = tidb_mysql::ALL_DB_PRIVS
            .iter()
            .chain(std::iter::once(&tidb_mysql::GrantPriv));
        let value = if grant { "'Y'" } else { "'N'" };
        let assignments: Vec<String> = scope
            .clone()
            .filter(|priv_| mask & priv_.bit() != 0)
            .map(|priv_| format!("{}={value}", priv_.user_table_column()))
            .collect();
        if grant && !self.db_user_exists(user, host, db)? {
            self.run_user_table_write(&format!(
                "INSERT INTO mysql.db (Host, User, DB) VALUES ({}, {}, {})",
                sql_str(host),
                sql_str(user),
                sql_str(db)
            ))?;
        }
        if !assignments.is_empty() {
            self.run_user_table_write(&format!(
                "UPDATE mysql.db SET {} WHERE {key}",
                assignments.join(",")
            ))?;
        }
        if !grant {
            let all_no: Vec<String> = scope
                .map(|priv_| format!(" AND {}='N'", priv_.user_table_column()))
                .collect();
            self.run_user_table_write(&format!(
                "DELETE FROM mysql.db WHERE {key}{}",
                all_no.concat()
            ))?;
        }
        Ok(())
    }

    /// Go `checkAndInitTablePriv` + `composeTablePrivUpdateForGrant` and
    /// `composeTablePrivUpdateForRevoke`: the account's `mysql.tables_priv`
    /// row, its `Table_priv`/`Column_priv` sets edited as Go edits the
    /// strings it reads back. A grant of `ALL` replaces both sets with
    /// `AllTablePrivs`/`AllColumnPrivs`; a revoke deletes the row once
    /// `Table_priv` is empty.
    fn mirror_table_privs(
        &mut self,
        user: &str,
        host: &str,
        db: &str,
        table: &str,
        privs: &[tidb_mysql::PrivilegeType],
        all: Option<(Vec<tidb_mysql::PrivilegeType>, Vec<tidb_mysql::PrivilegeType>)>,
        grant: bool,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let key = format!(
            "User={} AND Host={} AND DB={} AND Table_name={}",
            sql_str(user),
            sql_str(host),
            sql_str(db),
            sql_str(table)
        );
        let rows = self.user_table_rows(&format!(
            "SELECT Table_priv, Column_priv FROM mysql.tables_priv WHERE {key}"
        ))?;
        // A statement naming only column privileges reaches
        // `checkAndInitTablePriv` (GRANT) but never `grantTableLevel` /
        // `revokeTablePriv`: the row exists, its sets and Grantor untouched.
        if privs.is_empty() && all.is_none() {
            if grant && rows.is_empty() {
                self.run_user_table_write(&format!(
                    "INSERT INTO mysql.tables_priv (Host, User, DB, Table_name, Table_priv, \
                     Column_priv) VALUES ({}, {}, {}, {}, '', '')",
                    sql_str(host),
                    sql_str(user),
                    sql_str(db),
                    sql_str(table)
                ))?;
            }
            return Ok(());
        }
        let (mut table_privs, mut column_privs) = match rows.first() {
            Some(row) => (
                set_from_string(&datum_text(&row[0])),
                set_from_string(&datum_text(&row[1])),
            ),
            None if grant => {
                self.run_user_table_write(&format!(
                    "INSERT INTO mysql.tables_priv (Host, User, DB, Table_name, Table_priv, \
                     Column_priv) VALUES ({}, {}, {}, {}, '', '')",
                    sql_str(host),
                    sql_str(user),
                    sql_str(db),
                    sql_str(table)
                ))?;
                (Vec::new(), Vec::new())
            }
            None => return Ok(()),
        };
        if grant {
            // Go `tablePrivsForGrantTarget`: what ALL means on the target.
            if let Some((all_table_privs, all_column_privs)) = &all {
                table_privs = all_table_privs.iter().map(|priv_| priv_.set_name().to_owned()).collect();
                column_privs = all_column_privs.iter().map(|priv_| priv_.set_name().to_owned()).collect();
            }
            for priv_ in privs {
                // `ALL`'s own expansion is the target's set above; only what
                // it does not cover (the GRANT OPTION) is added.
                if all.is_some() && tidb_mysql::ALL_TABLE_PRIVS.contains(priv_) {
                    continue;
                }
                add_to_set(&mut table_privs, priv_.set_name());
                if tidb_mysql::ALL_COLUMN_PRIVS.contains(priv_) {
                    add_to_set(&mut column_privs, priv_.set_name());
                }
            }
        } else {
            for priv_ in privs {
                delete_from_set(&mut table_privs, priv_.set_name());
                delete_from_set(&mut column_privs, priv_.set_name());
            }
        }
        let update = format!(
            "UPDATE mysql.tables_priv SET Table_priv={}, Column_priv={}, Grantor={} WHERE {key}",
            sql_str(&table_privs.join(",")),
            sql_str(&column_privs.join(",")),
            sql_str(&self.grantor())
        );
        if grant {
            self.run_user_table_write(&update)?;
        } else {
            self.run_user_table_write_on_statement_ctx(&update)?;
        }
        if !grant && table_privs.is_empty() {
            self.run_user_table_write_on_statement_ctx(&format!("DELETE FROM mysql.tables_priv WHERE {key}"))?;
        }
        Ok(())
    }

    /// Go `checkAndInitColumnPriv` + `composeColumnPrivUpdateForGrant` and
    /// `revokeColumnPriv`: each column's `mysql.columns_priv` row, its
    /// `Column_priv` set edited as Go edits it; a revoke deletes a row once
    /// the set is empty.
    fn mirror_column_privs(
        &mut self,
        user: &str,
        host: &str,
        db: &str,
        table: &str,
        columns: &[(String, u64)],
        grant: bool,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        for (column, mask) in columns {
            let key = format!(
                "User={} AND Host={} AND DB={} AND Table_name={} AND Column_name={}",
                sql_str(user),
                sql_str(host),
                sql_str(db),
                sql_str(table),
                sql_str(column)
            );
            let rows = self.user_table_rows(&format!(
                "SELECT Column_priv FROM mysql.columns_priv WHERE {key}"
            ))?;
            let mut column_privs = match rows.first() {
                Some(row) => set_from_string(&datum_text(&row[0])),
                None if grant => {
                    self.run_user_table_write(&format!(
                        "INSERT INTO mysql.columns_priv (Host, User, DB, Table_name, \
                         Column_name, Column_priv) VALUES ({}, {}, {}, {}, {}, '')",
                        sql_str(host),
                        sql_str(user),
                        sql_str(db),
                        sql_str(table),
                        sql_str(column)
                    ))?;
                    Vec::new()
                }
                None => continue,
            };
            for priv_ in tidb_mysql::ALL_COLUMN_PRIVS {
                if mask & priv_.bit() == 0 {
                    continue;
                }
                if grant {
                    add_to_set(&mut column_privs, priv_.set_name());
                } else {
                    delete_from_set(&mut column_privs, priv_.set_name());
                }
            }
            let update = format!(
                "UPDATE mysql.columns_priv SET Column_priv={} WHERE {key}",
                sql_str(&column_privs.join(","))
            );
            if grant {
                self.run_user_table_write(&update)?;
            } else {
                self.run_user_table_write_on_statement_ctx(&update)?;
            }
            if !grant && column_privs.is_empty() {
                self.run_user_table_write_on_statement_ctx(&format!("DELETE FROM mysql.columns_priv WHERE {key}"))?;
            }
        }
        Ok(())
    }

    /// Go `grantDynamicPriv` (`REPLACE INTO mysql.global_grants`) and
    /// `revokeDynamicPriv` (`DELETE`); `name` is upper-cased as Go stores it.
    fn mirror_dynamic_priv(
        &mut self,
        user: &str,
        host: &str,
        name: &str,
        grant_option: Option<bool>,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let name = tidb_hack::go_to_upper(name);
        match grant_option {
            Some(with_grant) => self.run_user_table_write(&format!(
                "REPLACE INTO mysql.global_grants (user,host,priv,with_grant_option) VALUES \
                 ({}, {}, {}, {})",
                sql_str(user),
                sql_str(host),
                sql_str(&name),
                if with_grant { "'Y'" } else { "'N'" }
            )),
            None => self.run_user_table_write(&format!(
                "DELETE FROM mysql.global_grants WHERE user = {} AND host = {} AND priv = {}",
                sql_str(user),
                sql_str(host),
                sql_str(&name)
            )),
        }
    }

    /// Go `revokeGlobalPriv` for `ALL`: every dynamic privilege of the
    /// account goes with it.
    fn mirror_revoke_all_dynamic(
        &mut self,
        user: &str,
        host: &str,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        self.run_user_table_write(&format!(
            "DELETE FROM mysql.global_grants WHERE user = {} AND host = {}",
            sql_str(user),
            sql_str(host)
        ))
    }

    /// The account's `mysql.global_priv` row as Go writes it: `GRANT ...
    /// REQUIRE` (`checkAndInitGlobalPriv` + `grantGlobalPriv`), `CREATE USER`
    /// (`INSERT IGNORE`) and `ALTER USER` (`ON DUPLICATE KEY UPDATE`). `json`
    /// is the registry's policy, re-encoded in Go's `GlobalPrivValue` field
    /// order.
    fn mirror_global_priv(
        &mut self,
        user: &str,
        host: &str,
        json: &str,
        write: GlobalPrivWrite,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let privilege = sql_str(&go_global_priv_json(json));
        let (host_lit, user_lit) = (sql_str(host), sql_str(user));
        match write {
            GlobalPrivWrite::Grant => {
                if self
                    .user_table_rows(&format!(
                        "SELECT 1 FROM mysql.global_priv WHERE User={user_lit} AND Host={host_lit}"
                    ))?
                    .is_empty()
                {
                    self.run_user_table_write(&format!(
                        "INSERT INTO mysql.global_priv (Host, User, PRIV) VALUES ({host_lit}, \
                         {user_lit}, '{{}}')"
                    ))?;
                }
                self.run_user_table_write(&format!(
                    "UPDATE mysql.global_priv SET PRIV={privilege} WHERE User={user_lit} AND \
                     Host={host_lit}"
                ))
            }
            GlobalPrivWrite::CreateUser => self.run_user_table_write(&format!(
                "INSERT IGNORE INTO mysql.global_priv (Host, User, Priv) VALUES ({host_lit}, \
                 {user_lit}, {privilege})"
            )),
            GlobalPrivWrite::AlterUser => self.run_user_table_write(&format!(
                "INSERT INTO mysql.global_priv (Host, User, Priv) VALUES ({host_lit}, \
                 {user_lit}, {privilege}) ON DUPLICATE KEY UPDATE Priv = values(Priv)"
            )),
        }
    }

    /// One write of GRANT ROLE or SET DEFAULT ROLE; Go logs the text that failed.
    fn run_role_write(&mut self, sql: &str) -> Result<(), DriverError> {
        self.run_user_table_write(sql).inspect_err(|_| {
            tidb_logutil::bg_logger().error(&format!("Error occur when executing {sql}"), &[]);
        })
    }

    /// Go `executeGrantRole` (`INSERT IGNORE INTO mysql.role_edges`) and
    /// `executeRevokeRole` (the edge and the matching default role).
    fn mirror_role_edge(
        &mut self,
        role: (&str, &str),
        user: (&str, &str),
        grant: bool,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let (role_user, role_host) = (sql_str(role.0), sql_str(role.1));
        let (to_user, to_host) = (sql_str(user.0), sql_str(user.1));
        if grant {
            return self
                .run_role_write(&format!(
                    "INSERT IGNORE INTO mysql.role_edges (FROM_HOST, FROM_USER, TO_HOST, TO_USER) \
                     VALUES ({role_host},{role_user},{to_host},{to_user})"
                ))
                .map_err(|_| super::account::cannot_user("GRANT ROLE", format!("{}@{}", user.0, user.1)));
        }
        self.run_user_table_write(&format!(
            "DELETE IGNORE FROM mysql.role_edges WHERE FROM_HOST={role_host} and \
             FROM_USER={role_user} and TO_HOST={to_host} and TO_USER={to_user}"
        ))?;
        self.run_user_table_write(&format!(
            "DELETE IGNORE FROM mysql.default_roles WHERE DEFAULT_ROLE_HOST={role_host} and \
             DEFAULT_ROLE_USER={role_user} and HOST={to_host} and USER={to_user}"
        ))
    }

    /// Go `setDefaultRoleNone` / `setDefaultRoleRegular` / `setDefaultRoleAll`:
    /// the account's `mysql.default_roles` rows replaced.
    fn mirror_default_roles(
        &mut self,
        user: &str,
        host: &str,
        roles: Option<&[(String, String)]>,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let (user_lit, host_lit) = (sql_str(user), sql_str(host));
        self.run_role_write(&format!(
            "DELETE IGNORE FROM mysql.default_roles WHERE USER={user_lit} AND HOST={host_lit}"
        ))?;
        match roles {
            Some(roles) => {
                for (role_user, role_host) in roles {
                    self.run_role_write(&format!(
                        "INSERT IGNORE INTO mysql.default_roles values({host_lit}, {user_lit}, \
                         {}, {})",
                        sql_str(role_host),
                        sql_str(role_user)
                    ))?;
                }
                Ok(())
            }
            // `SET DEFAULT ROLE ALL`: every role granted to the account.
            None => self.run_role_write(&format!(
                "INSERT IGNORE INTO mysql.default_roles(HOST,USER,DEFAULT_ROLE_HOST,\
                 DEFAULT_ROLE_USER) SELECT TO_HOST,TO_USER,FROM_HOST,FROM_USER FROM \
                 mysql.role_edges WHERE TO_HOST={host_lit} AND TO_USER={user_lit}"
            )),
        }
    }

    /// Go `executeDropUser`'s deletes after `mysql.user` and
    /// `mysql.password_history`, in its order and with its spelling.
    fn mirror_drop_user_privileges(
        &mut self,
        user: &str,
        host: &str,
    ) -> Result<(), DriverError> {
        if !self.user_table_present() {
            return Ok(());
        }
        let (user, host) = (sql_str(user), sql_str(host));
        for (table, user_column, host_column) in [
            ("global_priv", "User", "Host"),
            ("db", "User", "Host"),
            ("tables_priv", "User", "Host"),
            ("columns_priv", "User", "Host"),
            ("role_edges", "TO_USER", "TO_HOST"),
            ("role_edges", "FROM_USER", "FROM_HOST"),
            ("default_roles", "DEFAULT_ROLE_USER", "DEFAULT_ROLE_HOST"),
            ("default_roles", "USER", "HOST"),
            ("global_grants", "User", "Host"),
        ] {
            self.run_user_table_write(&format!(
                "DELETE FROM mysql.{table} WHERE {host_column} = {host} and {user_column} = {user}"
            ))?;
        }
        Ok(())
    }
}

impl<S: AccountSession> UserTableExec for S {}

