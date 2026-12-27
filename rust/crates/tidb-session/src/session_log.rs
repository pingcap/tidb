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

//! What `pkg/session/session.go` puts into its logs: the connection's logger,
//! the session's description and a statement's text.

use tidb_driver_error::DriverError;
use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
use tidb_log::{Field, Value};
use tidb_logutil::zap_error;
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_terror::TerrorIdentity;

use crate::Session;

/// Go `sqlLogMaxLen`.
const SQL_LOG_MAX_LEN: usize = 1024;

/// The error a statement ended with, as its observation reports it.
#[derive(Debug)]
pub struct StatementFailure {
    /// Go `err.Error()`.
    pub text: String,
    /// The Go `*terror.Error` the failure was raised as.
    pub identity: Option<TerrorIdentity>,
    /// `ExecuteStmt` had returned: reading the statement's record set, or the
    /// client's file it asked for, failed.
    pub after_execute_stmt: bool,
}

impl From<&SqlQueryError> for StatementFailure {
    fn from(error: &SqlQueryError) -> Self {
        Self { text: error.error_string(), identity: error.identity, after_execute_stmt: false }
    }
}

impl From<&DriverError> for StatementFailure {
    fn from(error: &DriverError) -> Self {
        let error = error.clone().to_mysql_error();
        Self { text: error.error_string(), identity: error.identity, after_execute_stmt: false }
    }
}

/// Go `errIsNoisy`: errors the client made, which are not logged.
pub(crate) fn err_is_noisy(identity: Option<TerrorIdentity>) -> bool {
    [&tidb_kv::ERR_KEY_EXISTS, &tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET]
        .iter()
        .any(|noisy| identity == Some(noisy.identity()))
}

impl Session {
    /// The running statement's logger, [`tidb_variable::vars::SessionVars::logger`].
    pub(crate) fn logger(&self) -> tidb_log::Logger {
        self.vars().logger()
    }

    /// Go `session.GetSQLLabel`.
    pub(crate) fn get_sql_label(&self) -> &'static str {
        if self.vars().restricted_sql {
            "internal"
        } else {
            "general"
        }
    }

    pub(crate) fn sql_label_field(&self) -> Field {
        Field::new("label", Value::Str(self.get_sql_label().to_owned()))
    }

    /// Go `session.String`: the map's keys in order, the user's fields as
    /// `UserIdentity` declares them.
    pub(crate) fn string(&self) -> String {
        #[derive(serde::Serialize)]
        struct Data<'a> {
            #[serde(rename = "currDBName")]
            current_db: &'a str,
            id: u64,
            #[serde(rename = "lastInsertID", skip_serializing_if = "Option::is_none")]
            last_insert_id: Option<u64>,
            #[serde(rename = "preparedStmtCount", skip_serializing_if = "Option::is_none")]
            prepared_stmt_count: Option<i64>,
            #[serde(rename = "snapshotTS", skip_serializing_if = "Option::is_none")]
            snapshot_ts: Option<u64>,
            status: u32,
            #[serde(rename = "strictMode")]
            strict_mode: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            txn: Option<String>,
            #[serde(serialize_with = "tidb_model::table::user_identity_serde::serialize")]
            user: Option<&'a tidb_parser::auth::UserIdentity>,
        }
        let vars = self.vars();
        let non_zero = |value: u64| (value != 0).then_some(value);
        let start_ts = u64::try_from(vars.current_tso.value()).unwrap_or(0);
        serde_json::to_string_pretty(&Data {
            current_db: &vars.current_db,
            id: self.connection_id(),
            last_insert_id: self.published_last_insert_id.read().and_then(non_zero),
            prepared_stmt_count: Some(vars.prepared_stmt_entries()).filter(|count| *count > 0),
            snapshot_ts: non_zero(vars.snapshot_ts()),
            status: u32::from(self.server_status_in_trans()) | (u32::from(self.is_autocommit()) << 1),
            strict_mode: vars.sql_mode().has_strict_mode(),
            txn: non_zero(start_ts).map(|start_ts| start_ts.to_string()),
            user: vars.user.as_deref(),
        })
        .unwrap_or_default()
    }

    /// Go `sqlForLog` of the running statement.
    pub(crate) fn sql_for_log(&self) -> String {
        let Some(observation) = &self.statement_observation else {
            return String::new();
        };
        let mut sql = self.text_to_log(observation, false).into_bytes();
        let len = sql.len();
        if len > SQL_LOG_MAX_LEN {
            sql.truncate(SQL_LOG_MAX_LEN);
            sql.extend_from_slice(format!("(len:{len})").as_bytes());
        }
        tidb_variable::slow_log::query_replacer(&String::from_utf8_lossy(&sql))
    }

    /// Go `ExecuteStmt`'s log of a statement that failed to compile; an internal
    /// one is not logged, nor an EXECUTE that names no prepared statement, which
    /// `ResetContextOfStmt` refuses before compiling.
    pub(crate) fn log_compile_failure(&self, sql: &str, failure: &StatementFailure) {
        let unknown_system_var = tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR.identity();
        let stmt_not_found = tidb_plannererrors::ERR_STMT_NOT_FOUND.identity();
        if self.vars.restricted_sql || failure.identity.is_some_and(|id| id == unknown_system_var || id == stmt_not_found) {
            return;
        }
        let sql = tidb_parser::normalize(sql, self.redact_mode());
        let expected = sql == "select $$";
        let fields = [zap_error(&failure.text), Field::new("SQL", Value::Str(sql))];
        if expected {
            self.logger().debug("compile SQL failed, expected for this query", &fields);
        } else {
            self.logger().warn("compile SQL failed", &fields);
        }
    }

    /// Go `handlePessimisticDML`'s log of the transaction it ends.
    pub(crate) fn log_abort_for_lazy_uniqueness_check(&self, error: &SqlQueryError) {
        let text = self.statement_observation.as_ref().map_or("", |observation| &observation.source.text);
        let (start_ts, for_update_ts) = self.txn_start_and_for_update_ts();
        self.logger().info(
            "Transaction abort for the safety of lazy uniqueness check. Note this may not be a uniqueness violation.",
            &[
                zap_error(error.error_string()),
                Field::new("statement", Value::Str(tidb_parser::normalize(text, self.redact_mode()))),
                Field::new("conn", Value::U64(self.vars.connection_id.unwrap_or(0))),
                Field::new("txnStartTS", Value::U64(start_ts)),
                Field::new("forUpdateTS", Value::U64(for_update_ts)),
            ],
        );
    }

    /// Go `ExecuteStmt`'s log of a statement whose run failed. A failure after
    /// `ExecuteStmt` is the connection's to log.
    pub(crate) fn log_run_failure(&self, failure: &StatementFailure) {
        if failure.after_execute_stmt || err_is_noisy(failure.identity) {
            return;
        }
        self.logger().warn(
            "run statement failed",
            &[
                Field::new("schemaVersion", Value::I64(self.info_schema_version().unwrap_or(0))),
                zap_error(&failure.text),
                Field::new("session", Value::Str(self.string())),
            ],
        );
    }

    /// Go `handleAssertionFailure`'s log: the key a commit found in a state its
    /// statement had ruled out, with the key's history in the store.
    pub(crate) fn log_assertion_failure(&self, error: &SqlQueryError) {
        let Some(failed) = error.cause_of::<tikv_client::proto::kvrpcpb::AssertionFailed>() else {
            return;
        };
        let mode = self.redact_log_mode();
        if mode == "ON" {
            return;
        }
        let key = failed.key.as_slice();
        let is_record = tidb_tablecodec::is_record_key(key);
        let table = if is_record || tidb_tablecodec::table_key::is_index_key(key) {
            let id = tidb_tablecodec::table_key::decode_table_id(key);
            let Some(table) = tidb_telemetry::Session::info_schema(self).physical_table_info_by_id(id) else {
                let key = tidb_tablecodec::table_key::hex(key);
                let fields = [Field::new("tableID", Value::I64(id)), Field::new("key", Value::Str(key))];
                self.logger().warn("cannot find table by id", &fields);
                return;
            };
            // Reading the store parks, which must not hold the table's lock.
            let table = table.read().clone();
            Some(table)
        } else {
            None
        };
        let index = match &table {
            Some(table) if !is_record => {
                let id = match tidb_tablecodec::table_key::decode_index_key(key) {
                    Ok((_, id, _)) => id,
                    Err(error) => {
                        self.logger().error("assertion failed but cannot decode index key", &[zap_error(error)]);
                        return;
                    }
                };
                let Some(index) = table.indices.iter_deref().find(|index| index.read().id == id) else {
                    return;
                };
                let index = index.read().clone();
                Some(index)
            }
            _ => None,
        };
        let decode = match (&index, &table) {
            (Some(index), _) => Some(tidb_logutil_consistency::decode_index_mvcc_data(index)),
            (None, Some(table)) => Some(tidb_logutil_consistency::decode_row_mvcc_data(table)),
            (None, None) => None,
        };
        let history = tidb_logutil_consistency::get_mvcc_by_key(&*self.region_store(), Some(key), decode.as_deref());
        self.logger().error(
            "assertion failed",
            &[
                Field::new("message", Value::Str(error.error_string())),
                Field::new("mvcc history", Value::Str(tidb_redact::string_cow(&mode, history.as_str()).into_owned())),
            ],
        );
    }

    /// Go `s.retry`'s `TransactionRetry` sample: how many times the statement
    /// was replayed.
    pub(crate) fn observe_txn_retries(&self, retries: u32) {
        use crate::session_metrics::{TRANSACTION_RETRY_GENERAL, TRANSACTION_RETRY_INTERNAL};
        let series = if self.vars().restricted_sql { &TRANSACTION_RETRY_INTERNAL } else { &TRANSACTION_RETRY_GENERAL };
        series.observe(f64::from(retries));
    }
}
