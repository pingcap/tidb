// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go session.Auth's durable failed-login transactions over the shared SQL owner.

use super::*;
use crate::domain::configured_user_store::{
    AuthenticationFailure, ConfiguredUserStore,
};
use tidb_privilege::account_policy::ParseJsonError;
use tidb_privilege::{LoginPolicyAction, PasswordLocking};
use tidb_sqlescape::SqlArg;

pub(crate) struct LoginStorage(Weak<Domain>);

/// Go's login-failure accounting (`FAILED_LOGIN_ATTEMPTS` / `PASSWORD_LOCK_TIME`), run on the domain's internal sessions.
pub trait DomainLoginPolicy {
    /// Lets `users` record login failures through this domain's sessions.
    fn attach_login_storage(self: &Arc<Self>, users: &ConfiguredUserStore);
}

impl DomainLoginPolicy for Domain {
    fn attach_login_storage(self: &Arc<Self>, users: &ConfiguredUserStore) {
        users.attach_login_storage(Arc::new(LoginStorage(Arc::downgrade(self))));
    }
}

impl LoginStorage {
    /// Records `action` for `user`@`host`.
    pub(crate) fn apply(
        &self,
        user: &str,
        host: &str,
        action: LoginPolicyAction,
    ) -> Result<(), AuthenticationFailure> {
        let domain = self.domain().map_err(AuthenticationFailure::Storage)?;
        with_login_session(&domain, |session| {
            let result = apply_login_policy_in_session(&domain, session, user, host, action);
            let reusable = !matches!(result, Err(AuthenticationFailure::Storage(_)));
            (result, reusable)
        })
        .map_err(AuthenticationFailure::Storage)?
    }

    /// The committed `Password_locking` of `user`@`host`, read without
    /// locking the row; `None` when the account or its attributes are gone.
    pub(crate) fn password_locking(&self, user: &str, host: &str) -> Result<Option<PasswordLocking>, MysqlError> {
        with_login_session(&self.domain()?, |session| {
            let result = escaped(
                "SELECT user_attributes FROM mysql.user WHERE User = %? AND Host = %?",
                &[user.into(), host.into()],
            )
            .and_then(|select| session.execute_internal(&select));
            let reusable = result.is_ok();
            (result, reusable)
        })??
        .first()
        .and_then(|row| match row.first() {
            Some(tidb_datatype::Datum::Json(json)) => Some(json.to_string()),
            _ => None,
        })
        .map(|attributes| {
            PasswordLocking::parse_json(Some(&attributes)).map(Option::unwrap_or_default).map_err(|error| match error {
                // Its text holds the raw value from `mysql.user`.
                ParseJsonError::Time(_) => MysqlError::unknown("invalid password lock timestamp in mysql.user"),
                ParseJsonError::Malformed(text) => MysqlError::unknown(text),
            })
        })
        .transpose()
    }
}

impl LoginStorage {
    fn domain(&self) -> Result<Arc<Domain>, MysqlError> {
        self.0.upgrade().ok_or_else(|| MysqlError::unknown("login storage session factory is stopped"))
    }
}

/// Runs `run` on one of the domain's internal sessions, which goes back to
/// its pool when `run` says it is reusable.
fn with_login_session<T>(
    domain: &Arc<Domain>,
    run: impl FnOnce(&mut ClusterServerSession<'_>) -> (T, bool),
) -> Result<T, MysqlError> {
    domain
        .advanced_sys_session_pool()
        .with_session(|lease| {
            lease.with_session_context(|context| {
                let (result, reusable) = cluster_stats_session(context)
                    .with_session(|session| Ok(run(session)))
                    .map_err(|error| tidb_syssession::SysSessionError::new(error.to_string()))?;
                if !reusable {
                    lease.avoid_reuse();
                }
                Ok(result)
            })
        })
        .map_err(|error| MysqlError::unknown(error.to_string()))
}

fn apply_login_policy_in_session(
    domain: &Domain,
    session: &mut ClusterServerSession<'_>,
    user: &str,
    host: &str,
    action: LoginPolicyAction,
) -> Result<(), AuthenticationFailure> {
    let storage_error = AuthenticationFailure::Storage;
    session
        .execute_internal("BEGIN PESSIMISTIC")
        .map_err(storage_error)?;
    let result = (|| -> Result<_, MysqlError> {
        let select = escaped(
            "SELECT user_attributes FROM mysql.user WHERE User=%? AND Host=%? FOR UPDATE",
            &[user.into(), host.into()],
        )?;
        let attributes = {
            let rows = session.execute_internal(&select)?;
            match rows.as_slice() {
                [row] => match row.first() {
                    Some(tidb_datatype::Datum::Json(json)) => json.to_string(),
                    _ => {
                        return Err(MysqlError::unknown(
                            "login user_attributes is NULL or not JSON",
                        ))
                    }
                },
                _ => {
                    return Err(MysqlError::unknown(
                        "login user_attributes row not found",
                    ))
                }
            }
        };
        let before = PasswordLocking::parse_json(Some(&attributes))
            .map_err(|error| MysqlError::unknown(error.to_string()))?
            .unwrap_or_default();
        let mut after = before;
        let admission = action.apply(&mut after, user, host, domain.privileges.clock().now_unix());
        if after != before {
            let patch = action.patch(&before, &after).to_string();
            let update = escaped("UPDATE mysql.user SET user_attributes=JSON_MERGE_PATCH(COALESCE(user_attributes, '{}'), %?) WHERE User=%? AND Host=%?", &[patch.as_str().into(), user.into(), host.into()])?;
            session.execute_internal(&update)?;
        }
        session.execute_internal("COMMIT")?;
        Ok((before, after, admission))
    })();
    let (before, after, admission) = match result {
        Ok(result) => result,
        Err(error) => {
            // An uncertain commit retains its fatal identity even if cleanup fails.
            let rollback = session.execute_internal("ROLLBACK");
            if !error.is_result_undetermined() {
                rollback.map_err(storage_error)?;
            }
            return Err(storage_error(error));
        }
    };
    if before.auto_account_locked != after.auto_account_locked {
        // Go: "Notification auto (un)lock" -- `NotifyUpdatePrivilege`
        // reloads the privileges from the tables and announces the change.
        domain.notify_update_privilege(vec![user.to_owned()]).map_err(AuthenticationFailure::Storage)?;
    }
    admission.map_err(AuthenticationFailure::AutoLocked)
}

fn escaped(sql: &str, arguments: &[SqlArg<'_>]) -> Result<String, MysqlError> {
    tidb_sqlexec::sql_with_params(sql, arguments)
        .map(std::borrow::Cow::into_owned)
        .map_err(|e| MysqlError::unknown(e.to_string()))
}
