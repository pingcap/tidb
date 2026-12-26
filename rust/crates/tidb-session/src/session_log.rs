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

use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
use tidb_log::{Field, Value};

use crate::Session;

/// Go `sqlLogMaxLen`.
const SQL_LOG_MAX_LEN: usize = 1024;

impl Session {
    /// Go `logutil.Logger(ctx)` of a statement: a connection's id and session
    /// alias travel in its ctx, an internal session has none.
    pub(crate) fn logger(&self) -> tidb_log::Logger {
        let logger = tidb_logutil::bg_logger();
        let vars = self.vars();
        let Some(connection_id) = vars.connection_id.filter(|_| !vars.restricted_sql) else {
            return logger;
        };
        let logger = tidb_logutil::with_conn_id(&logger, connection_id);
        match vars.session_alias() {
            "" => logger,
            alias => tidb_logutil::with_session_alias(&logger, alias),
        }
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

    /// Go `session.String`.
    pub(crate) fn string(&self) -> String {
        let vars = self.vars();
        let user = self.extension_user().map(|user| {
            serde_json::json!({
                "Username": user.username,
                "Hostname": user.hostname,
                "CurrentUser": user.current_user,
                "AuthUsername": user.auth_username,
                "AuthHostname": user.auth_hostname,
                "AuthPlugin": user.auth_plugin,
            })
        });
        let mut data = serde_json::json!({
            "id": self.connection_id(),
            "user": user,
            "currDBName": vars.current_db,
            "status": u32::from(self.server_status_in_trans()) | (u32::from(self.is_autocommit()) << 1),
            "strictMode": vars.sql_mode().has_strict_mode(),
        });
        if vars.snapshot_ts() != 0 {
            data["snapshotTS"] = vars.snapshot_ts().into();
        }
        if self.last_insert_id() > 0 {
            data["lastInsertID"] = self.last_insert_id().into();
        }
        if !self.prepared_statements.is_empty() {
            data["preparedStmtCount"] = self.prepared_statements.len().into();
        }
        serde_json::to_string_pretty(&data).unwrap_or_default()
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

    /// Go `s.retry`'s `TransactionRetry` sample: how many times the statement
    /// was replayed.
    pub(crate) fn observe_txn_retries(&self, retries: u32) {
        use crate::session_metrics::{TRANSACTION_RETRY_GENERAL, TRANSACTION_RETRY_INTERNAL};
        let series = if self.vars().restricted_sql { &TRANSACTION_RETRY_INTERNAL } else { &TRANSACTION_RETRY_GENERAL };
        series.observe(f64::from(retries));
    }
}
