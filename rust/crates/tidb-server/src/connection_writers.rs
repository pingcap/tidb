// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

//! The payloads of the packets a connection answers with.

use tidb_session::domain::resultset_source::StatementStatus;
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_server_internal_column::ColumnInfo;
use tidb_terror::MysqlError;
use tidb_variable::wire_status::WireStatus;

use crate::error_packet::{encode_error_packet, ErrorPacket};
use crate::resultset::ResultSetOptions;

/// An error of Go's `mysql.NewErr` / `mysql.NewErrf` as `clientConn.writeError`
/// answers it: only a `*terror.Error` keeps its code there, so the client
/// reads 1105 and the error's whole `Error()` text, code and state included.
pub(crate) fn plain_mysql_error(error: &tidb_mysql::errors::SqlError) -> MysqlError {
    MysqlError::unknown(error.to_string())
}

/// Go `TiDBContext.Prepare`: every parameter is described by
/// `&column.Info{Type: mysql.TypeBlob}`.
pub(crate) fn prepared_parameter_column() -> ColumnInfo {
    ColumnInfo {
        schema: Default::default(),
        table: Default::default(),
        org_table: Default::default(),
        name: Default::default(),
        org_name: Default::default(),
        column_length: 0,
        charset: 0,
        flag: 0,
        decimal: 0,
        type_code: tidb_mysql::types::TypeBlob,
        default_value: None,
    }
}

/// The only connection-lifetime part of an OK/EOF packet: what the client
/// negotiated at handshake.
///
/// Every [`ResultSetOptions`] this connection builds is built here, and this is
/// the one place a `status_flags` field is filled -- from a [`WireStatus`],
/// which cannot be a literal. That is the whole point: a fourth hardcoded
/// `SERVER_STATUS_AUTOCOMMIT` has nowhere to go.
#[derive(Clone, Copy)]
pub(crate) struct WireFraming {
    pub(crate) deprecate_eof: bool,
    pub(crate) protocol_41: bool,
}

impl WireFraming {
    /// `encoder` is Go's `clientConn.rsEncoder`: the connection's
    /// `@@character_set_results` policy, which `initResultEncoder` refreshes
    /// once per COMMAND rather than caching for the connection -- the
    /// variable can be `SET` between two statements, and the second one must
    /// go out in the new charset.
    pub(crate) fn result_set(
        self,
        status: WireStatus,
        warnings: u16,
        encoder: ResultEncoder,
    ) -> ResultSetOptions {
        self.result_set_with_status(StatementStatus::new(warnings, status), encoder)
    }

    /// Builds result-set framing while preserving the statement values that
    /// Go's `writeEOF` forwards to its deprecated-EOF OK packet.
    pub(crate) fn result_set_with_status(self, status: StatementStatus<'_>, encoder: ResultEncoder) -> ResultSetOptions {
        ResultSetOptions {
            affected_rows: status.affected_rows,
            last_insert_id: status.last_insert_id,
            info: status.info.into_owned(),
            status_flags: status.status.bits(),
            warnings: status.warnings,
            deprecate_eof: self.deprecate_eof,
            protocol_41: self.protocol_41,
            result_encoder: encoder,
        }
    }
}

/// Go's `errno.ErrAccessDenied` template, `pkg/parser/mysql/errname.go`:
/// `"Access denied for user '%-.48s'@'%-.64s' (using password: %s)"`.
/// `using_password` is `"YES"`/`"NO"` and is `"NO"` ONLY when the client sent
/// zero auth-response bytes (`pkg/server/conn.go`'s `hasPassword` — the same
/// rule at every one of Go's call sites, `pkg/server/conn.go`,
/// `pkg/privilege/privileges/privileges.go`, `pkg/session/session.go`: it
/// reflects what the CLIENT sent, not whether the account itself has a
/// password configured).
pub(crate) fn access_denied_message(user: &str, host: &str, auth_response: &[u8]) -> String {
    let using_password = if auth_response.is_empty() {
        "NO"
    } else {
        "YES"
    };
    format!("Access denied for user '{user}'@'{host}' (using password: {using_password})")
}

/// Go's `mysql.ErrAccountHasBeenLocked` template
/// (`pkg/errno/errname.go`): `"Access denied for user '%s'@'%s'. Account is
/// locked."`.
pub(crate) fn account_locked_message(user: &str, host: &str) -> String {
    format!("Access denied for user '{user}'@'{host}'. Account is locked.")
}

/// The packet Go `clientConn.writeError` sends for `error`.
pub(crate) fn error_payload(error: &MysqlError, protocol_41: bool) -> Vec<u8> {
    let mut extended = tidb_mysql::errors::SqlError {
        code: error.code,
        message: error.message.clone(),
        state: "HY000",
        identity: None,
    };
    tidb_errmsg::extend(Some(&mut extended));
    // An excerpt of the client's SQL (a parse error's `near` text) carries a
    // byte that is not UTF-8 as its `raw_bytes` escape; Go sends the bytes.
    let message = tidb_hack::raw_bytes::str_to_bytes(&extended.message);
    encode_error_packet(&ErrorPacket::new(error.code, error.state, message, protocol_41))
}

#[cfg(test)]
mod tests {
    use super::error_payload;
    use tidb_config::config_tree::config::{get_global_config, store_global_config};
    use tidb_config::config_tree::{Config, ErrorMessageExtension};
    use tidb_terror::MysqlError;

    struct ConfigRestore(Option<std::sync::Arc<Config>>);

    impl Drop for ConfigRestore {
        fn drop(&mut self) {
            if let Some(config) = self.0.take() {
                store_global_config(config);
            }
        }
    }

    #[test]
    fn error_packets_apply_configured_suffixes_and_preserve_raw_bytes() {
        if tidb_intest::isolate_process_globals() {
            return;
        }
        let _restore = ConfigRestore(Some(get_global_config().into()));
        let mut config = (*get_global_config()).clone();
        config.error_message_extensions = vec![ErrorMessageExtension {
            pattern: "^Access denied$".to_owned(),
            suffix: "see the operator guide.".to_owned(),
            ..Default::default()
        }];
        store_global_config(config);

        let message = |text: &str| error_payload(&MysqlError::new(1045, *b"28000", text), true)[9..].to_vec();
        assert_eq!(message("Access denied."), b"Access denied.");
        assert_eq!(message("Access denied"), b"Access denied, see the operator guide.");
        let raw = tidb_hack::raw_bytes::bytes_to_str(&[0xff, 0xfe]);
        assert_eq!(message(&raw), [0xff, 0xfe]);
    }
}
