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

//! Go `pkg/bindinfo/binding_operator.go`: the global-binding writes. Each
//! runs in one transaction of a pooled session that holds `mysql.bind_info`'s
//! lock row, and the cache is loaded again after it.

use chrono::{TimeDelta, Utc};
use tidb_driver_error::DriverError;
use tidb_hack::GoToLower;
use tidb_sqlescape::SqlArg;
use tidb_syssession::GetSessionVars as _;

use crate::binding::{
    Binding, BIND_INFO_COLUMNS, STATUS_DELETED, STATUS_DISABLED, STATUS_ENABLED, STATUS_USING,
};
use crate::binding_handle::{lease, BindingHandle, BindingSessionContext, LOCK_BIND_INFO_SQL};
use crate::binding_utils::{call_with_sctx, exec, exec_rows};

/// Go `types.NewTime(types.FromGoTime(time.Now().Add(offset)),
/// mysql.TypeTimestamp, 6).String()`, in the session's zone.
fn now_timestamp(sctx: &dyn BindingSessionContext, offset: TimeDelta) -> String {
    (Utc::now() + offset).with_timezone(&sctx.location()).format("%Y-%m-%d %H:%M:%S%.6f").to_string()
}

/// Go `lockBindInfoTable`: "simulates `LOCK TABLE mysql.bind_info WRITE` by
/// acquiring a pessimistic lock on a special builtin row of mysql.bind_info",
/// which runs the binding writers of all nodes one after the other.
pub(crate) fn lock_bind_info_table(sctx: &dyn BindingSessionContext) -> Result<(), DriverError> {
    exec(sctx, LOCK_BIND_INFO_SQL, &[]).map(drop)
}

/// Go's plain `errors.New`, which a client sees as 1105.
fn plain_error(message: &str) -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::unknown(message))
}

impl BindingHandle {
    /// `f` in a transaction that holds `mysql.bind_info`'s lock row.
    fn write<T>(&self, f: impl FnOnce(&dyn BindingSessionContext) -> Result<T, DriverError>) -> Result<T, DriverError> {
        call_with_sctx(&**self.s_pool(), true, |sctx| {
            lock_bind_info_table(sctx)?;
            f(sctx)
        })
    }

    /// Go `bindingOperator.CreateBinding`, whose `prepareHints` the caller
    /// has run in its own session: each binding's older rows for the same
    /// statement become `deleted`, then the binding is inserted, and a
    /// warning the insert raised fails the operation.
    ///
    /// # Errors
    ///
    /// A statement's error, the insert's first warning, or the reload's error
    /// after the commit.
    pub fn create_binding(&self, bindings: &[Binding]) -> Result<(), DriverError> {
        self.write(|sctx| {
            for (i, binding) in bindings.iter().enumerate() {
                let update_ts = now_timestamp(sctx, TimeDelta::zero());
                exec(
                    sctx,
                    "UPDATE mysql.bind_info SET status = %?, update_time = %? WHERE original_sql = %? AND update_time < %?",
                    &[
                        SqlArg::from(STATUS_DELETED),
                        SqlArg::from(update_ts.as_str()),
                        SqlArg::from(binding.original_sql.as_str()),
                        SqlArg::from(update_ts.as_str()),
                    ],
                )?;
                // Go stores NULL for an empty digest.
                fn digest(digest: &str) -> SqlArg<'_> {
                    if digest.is_empty() {
                        SqlArg::Null
                    } else {
                        SqlArg::from(digest)
                    }
                }
                let db = binding.db.go_to_lower();
                exec(
                    sctx,
                    &format!(
                        "INSERT INTO mysql.bind_info({BIND_INFO_COLUMNS}, plan_digest) \
                         VALUES (%?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?)"
                    ),
                    &[
                        SqlArg::from(binding.original_sql.as_str()),
                        SqlArg::from(binding.bind_sql.as_str()),
                        SqlArg::from(db.as_str()),
                        SqlArg::from(binding.status),
                        SqlArg::from(update_ts.as_str()),
                        SqlArg::from(update_ts.as_str()),
                        SqlArg::from(binding.charset.as_str()),
                        SqlArg::from(binding.collation.as_str()),
                        SqlArg::from(binding.source),
                        digest(&binding.sql_digest),
                        digest(&binding.plan_digest),
                    ],
                )?;
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/bindinfo/CreateGlobalBindingNthFail")
                    .is_some_and(|value| value.int() == i as i64)
                {
                    return Err(plain_error("An injected error"));
                }
                // Go `execRows(sctx, "show warnings")`: a warning the insert
                // raised fails the operation with its message.
                let warnings = exec_rows(sctx, "show warnings", &[])?;
                if let Some(warning) = warnings.first() {
                    let message = warning.get(2).and_then(|datum| datum.sql_string().ok()).unwrap_or_default();
                    return Err(plain_error(&message));
                }
            }
            Ok(())
        })?;
        self.load_from_storage_to_cache(false, false)
    }

    /// Go `bindingOperator.DropBinding`: each digest's live rows become
    /// `deleted`, stamped one microsecond apart after now so that every
    /// `update_time < ts` comparison sees a strictly later time. Answers how
    /// many rows did.
    ///
    /// # Errors
    ///
    /// `sql digest is empty`, a statement's error, or the reload's after the
    /// commit.
    pub fn drop_binding(&self, sql_digests: &[String]) -> Result<u64, DriverError> {
        if sql_digests.is_empty() {
            return Err(plain_error("sql digest is empty"));
        }
        let deleted_rows = self.write(|sctx| {
            let mut deleted_rows = 0;
            for (i, sql_digest) in sql_digests.iter().enumerate() {
                let update_ts = now_timestamp(sctx, TimeDelta::microseconds(1 + i as i64));
                deleted_rows += exec(
                    sctx,
                    "UPDATE mysql.bind_info SET status = %?, update_time = %? WHERE sql_digest = %? AND update_time < %? AND status != %?",
                    &[
                        SqlArg::from(STATUS_DELETED),
                        SqlArg::from(update_ts.as_str()),
                        SqlArg::from(sql_digest.as_str()),
                        SqlArg::from(update_ts.as_str()),
                        SqlArg::from(STATUS_DELETED),
                    ],
                )?;
            }
            Ok(deleted_rows)
        })?;
        self.load_from_storage_to_cache(false, false)?;
        Ok(deleted_rows)
    }

    /// Go `bindingOperator.SetBindingStatus`: whether a binding of
    /// `sql_digest` moved to `new_status` (disabling covers both `enabled`
    /// and `using`).
    ///
    /// # Errors
    ///
    /// The statement's error, or the reload's after the commit.
    pub fn set_binding_status(&self, new_status: &str, sql_digest: &str) -> Result<bool, DriverError> {
        let (old_status0, old_status1) = if new_status == STATUS_DISABLED {
            (STATUS_USING, STATUS_ENABLED)
        } else if new_status == STATUS_ENABLED {
            (STATUS_DISABLED, STATUS_DISABLED)
        } else {
            ("", "")
        };
        let affected = self.write(|sctx| {
            let update_ts = now_timestamp(sctx, TimeDelta::zero());
            exec(
                sctx,
                "UPDATE mysql.bind_info SET status = %?, update_time = %? WHERE sql_digest = %? AND update_time < %? AND status IN (%?, %?)",
                &[
                    SqlArg::from(new_status),
                    SqlArg::from(update_ts.as_str()),
                    SqlArg::from(sql_digest),
                    SqlArg::from(update_ts.as_str()),
                    SqlArg::from(old_status0),
                    SqlArg::from(old_status1),
                ],
            )
        })?;
        self.load_from_storage_to_cache(false, false)?;
        Ok(affected > 0)
    }

    /// Go `bindingOperator.GCBinding`: `deleted` rows older than ten leases,
    /// which every node has observed, are physically removed.
    ///
    /// # Errors
    ///
    /// The statement's error.
    pub fn gc_binding(&self) -> Result<(), DriverError> {
        self.write(|sctx| {
            let ten_leases = TimeDelta::from_std(10 * lease()).unwrap_or(TimeDelta::MAX);
            let update_time = now_timestamp(sctx, -ten_leases);
            exec(
                sctx,
                "DELETE FROM mysql.bind_info WHERE status = 'deleted' and update_time < %?",
                &[SqlArg::from(update_time.as_str())],
            )
            .map(drop)
        })
    }
}
