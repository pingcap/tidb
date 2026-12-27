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

//! Go `terror.Error` as one wire value: the code / SQLSTATE / message triple
//! plus the Go class identity, which every reporting surface (the protocol,
//! `SHOW WARNINGS`, the log) reads. Lives beside [`tidb_mysql::errors::SqlError`], the
//! `mysql.SQLError` view it is converted from.

use std::any::Any;
use std::sync::Arc;

use crate::{TerrorError, TerrorIdentity, ERR_RESULT_UNDETERMINED};

/// The MySQL error a driver failure becomes on the wire, which is also what
/// `SHOW WARNINGS` reports for a failed statement.
///
/// Go attaches the code, the SQLSTATE and the rendered message to the error
/// itself (`terror.Error`), so every surface that reports an error -- the
/// protocol, `SHOW WARNINGS`, the log -- reads the same three fields. This
/// keeps that single source of truth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MysqlError {
    /// MySQL error number.
    pub code: u16,
    /// Five-byte SQLSTATE.
    pub state: [u8; 5],
    /// The rendered message.
    pub message: String,
    /// The Go `*terror.Error` identity (class and code) this failure was
    /// raised as, `None` where Go raised a plain `errors.New` / `Errorf`
    /// error (wire code 1105, no class).
    ///
    /// Go keeps the class on the error VALUE: `Error()` prints
    /// `[<class>:<code>]<message>` and `terror.ToSQLError` drops the prefix
    /// for the wire. The wire message is only half of what an error is -- the
    /// other half reaches `@@tidb_last_query_info`, persisted DDL job errors,
    /// and every message that embeds `err.Error()`. Codes are not unique across
    /// classes, so the class travels with the error from the raise site that
    /// names the Go definition and is never recovered from the code.
    pub identity: Option<TerrorIdentity>,
    /// The messages Go's `errors.Annotate` / `Annotatef` put in front of
    /// this failure, outermost first and joined by `": "`. Go reports the
    /// CAUSE to the client and in `SHOW WARNINGS` (`errors.Cause`), so the
    /// wire [`Self::message`] stays the cause's; only `Error()`
    /// ([`Self::error_string`]) carries the annotation.
    pub annotation: Option<String>,
    /// The typed error this was rendered from, when one was (Go keeps the
    /// typed error under its wrapping, `errors.Cause`): a deadlock, which the
    /// transaction's provider logs before it retries; a failed assertion,
    /// whose key's history the session logs; a write conflict, whose text the
    /// session rewrites with table names.
    cause: Option<ErrorCause>,
}

/// The typed error under a [`MysqlError`], of whatever layer raised it.
/// It is provenance, not identity: two failures with the same client-visible
/// triple are equal whether or not either remembers its cause.
#[derive(Clone)]
struct ErrorCause(Box<Arc<dyn Any + Send + Sync>>);

impl std::fmt::Debug for ErrorCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ErrorCause")
    }
}

impl PartialEq for ErrorCause {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ErrorCause {}

// Cold constructors, as `TerrorError`'s generators are.
impl MysqlError {
    /// Go `ErrX.Equal(err)` / `terror.ErrorEqual(err, ErrX)`: whether this
    /// failure was raised as Go's `proto` (same class and code).
    #[must_use]
    pub fn equal(&self, proto: &TerrorError) -> bool {
        self.identity == Some(proto.identity())
    }

    /// Converts a Go terror error using its registered wire code, SQLSTATE,
    /// message, and class identity.
    #[cold]
    pub fn from_terror(error: &TerrorError) -> Self {
        Self::from_sql_error(error.to_sql_error())
    }

    /// The failure a boxed Go `error` is: the `*terror.Error` (or wire
    /// triple) at its root cause, else a plain error with its text.
    #[cold]
    pub fn of_cause(error: &(dyn std::error::Error + 'static)) -> Self {
        let cause = crate::root_cause(error);
        if let Some(error) = cause.downcast_ref::<Self>() {
            return error.clone();
        }
        match cause.downcast_ref::<TerrorError>() {
            Some(error) => Self::from_terror(error),
            None => Self::unknown(error.to_string()),
        }
    }

    /// This failure where a `*terror.Error` carries it; a plain error keeps
    /// its text under the unknown code.
    #[must_use]
    pub fn to_terror(&self) -> TerrorError {
        match self.identity {
            Some(identity) => TerrorError::synthesize(identity.class(), identity.code(), self.message.clone()),
            None => TerrorError::compatible(crate::TerrorCode::new(1105), self.message.clone()),
        }
    }

    /// Converts a generated terror error, reusing its owned message.
    #[cold]
    pub fn from_owned_terror(error: TerrorError) -> Self {
        Self::from_sql_error(error.into_sql_error())
    }

    /// A coded failure that has no Go `terror` definition at all -- Go either
    /// raises it through `mysql.NewErr` (a `*mysql.SQLError`, no class) or
    /// never raises it and the Rust tier invented the path. The SQLSTATE is
    /// still the code's own (`NewErr`'s `MySQLState` lookup). Everything Go
    /// raises through a `terror.Error` must name its definition with
    /// [`Self::from_terror`] instead.
    #[cold]
    pub fn sql_error(code: u16, message: impl Into<String>) -> Self {
        let mut state = [0u8; 5];
        state.copy_from_slice(tidb_mysql::errors::mysql_state(code).as_bytes());
        Self::new(code, state, message)
    }

    /// A wire triple that remembers its Go identity: the form
    /// `ExecError::Killed`, statistics, transaction and variable failures
    /// carry between layers where Go passes the `error` value itself.
    #[cold]
    pub fn from_sql_error(error: tidb_mysql::errors::SqlError) -> Self {
        let mut state = [0u8; 5];
        state.copy_from_slice(error.state.as_bytes());
        Self {
            code: error.code,
            state,
            message: error.message,
            identity: error.identity,
            annotation: None,
            cause: None,
        }
    }

    /// The failure of an already-rendered `(code, state, message)` triple,
    /// which has no Go class.
    #[cold]
    pub fn new(code: u16, state: [u8; 5], message: impl Into<String>) -> Self {
        Self {
            code,
            state,
            message: message.into(),
            identity: None,
            annotation: None,
            cause: None,
        }
    }

    /// Go `error.Error()` for this failure: `[<class>:<code>]<message>` for a
    /// `*terror.Error`, the bare message for a plain error. This is the text
    /// `@@tidb_last_query_info`, persisted job errors, logs and every
    /// `...err.Error()` embedding carry; the wire message is [`Self::message`]
    /// alone (`terror.ToSQLError` drops the prefix).
    #[must_use]
    pub fn error_string(&self) -> String {
        match &self.annotation {
            Some(annotation) => format!("{annotation}: {}", self.cause_error_string()),
            None => self.cause_error_string(),
        }
    }

    /// Go `errors.Annotate(err, message)`: `message` in front of this
    /// failure's `Error()`, the wire message unchanged (Go writes
    /// `errors.Cause(err)` to the client).
    #[must_use]
    pub fn annotate(mut self, message: &str) -> Self {
        self.annotation = Some(match self.annotation.take() {
            Some(inner) => format!("{message}: {inner}"),
            None => message.to_owned(),
        });
        self
    }

    /// Replaces the `errors.Annotate` messages in front of this failure.
    #[must_use]
    pub fn with_annotation(mut self, annotation: Option<String>) -> Self {
        self.annotation = annotation;
        self
    }

    /// `Error()` of the cause alone (Go `errors.Cause(err).Error()`).
    fn cause_error_string(&self) -> String {
        match self.identity {
            Some(identity) => {
                // `pingcap/errors` prints the bare code where the class has no
                // registered description.
                if identity.class().description().is_empty() {
                    format!("[{}]{}", identity.code().value(), self.message)
                } else {
                    format!("[{}]{}", identity.rfc_code(), self.message)
                }
            }
            None => self.message.clone(),
        }
    }

    /// The failure with the Go identity it was raised as, if any.
    #[must_use]
    pub fn with_identity(mut self, identity: impl Into<Option<TerrorIdentity>>) -> Self {
        self.identity = identity.into();
        self
    }

    /// Remembers the typed error this failure was rendered from.
    #[must_use]
    pub fn with_cause<T: Any + Send + Sync>(mut self, cause: T) -> Self {
        self.cause = Some(ErrorCause(Box::new(Arc::new(cause))));
        self
    }

    /// The typed error this failure was rendered from, when it is a `T`
    /// (Go `errors.Cause` asserted to its type).
    #[must_use]
    pub fn cause_of<T: Any>(&self) -> Option<&T> {
        self.cause.as_ref()?.0.downcast_ref::<T>()
    }

    /// Whether this failure remembers a typed cause.
    #[must_use]
    pub fn has_cause(&self) -> bool {
        self.cause.is_some()
    }

    /// The one failure whose answer is "nobody knows", not "it failed": Go
    /// `terror.ErrResultUndetermined`. A client that receives an ordinary
    /// error may retry, which applies the statement twice if its commit did
    /// land.
    #[must_use]
    pub fn result_undetermined() -> Self {
        Self::from_terror(&ERR_RESULT_UNDETERMINED)
    }

    /// Go `terror.ErrResultUndetermined.Equal(err)`: the caller closes the
    /// connection without an ERR packet, as Go does.
    #[must_use]
    pub fn is_result_undetermined(&self) -> bool {
        self.equal(&ERR_RESULT_UNDETERMINED)
    }

    /// Go's catch-all `ER_UNKNOWN_ERROR` (1105), whose SQLSTATE is HY000.
    pub fn unknown(message: impl Into<String>) -> Self {
        Self::new(1105, *b"HY000", message)
    }
}

impl std::fmt::Display for MysqlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for MysqlError {}

impl From<String> for MysqlError {
    #[cold]
    fn from(message: String) -> Self {
        Self::unknown(message)
    }
}

impl From<&str> for MysqlError {
    #[cold]
    fn from(message: &str) -> Self {
        Self::unknown(message)
    }
}

impl From<tidb_mysql::errors::SqlError> for MysqlError {
    #[cold]
    fn from(error: tidb_mysql::errors::SqlError) -> Self {
        Self::from_sql_error(error)
    }
}

#[cfg(test)]
mod annotate_tests {
    use super::MysqlError;

    /// Go `errors.Annotate`: `Error()` reads `outer: inner: cause` while
    /// `errors.Cause` -- what the client sees -- is the cause alone.
    #[test]
    fn annotations_prefix_error_string_but_not_the_wire_message() {
        let error = MysqlError::unknown("mlog purge lock conflict").annotate("inner").annotate("outer");
        assert_eq!(error.message, "mlog purge lock conflict");
        assert_eq!(error.code, 1105);
        assert_eq!(error.error_string(), "outer: inner: mlog purge lock conflict");
        assert_eq!(MysqlError::unknown("plain").error_string(), "plain");
    }

    #[test]
    fn owned_terror_conversion_reuses_the_message() {
        let message = "数据".repeat(8192);
        let allocation = message.as_ptr();
        let error = crate::ERR_CRITICAL.generate(message);
        let borrowed = MysqlError::from_terror(&error);
        let owned = MysqlError::from_owned_terror(error);
        assert_eq!(owned, borrowed);
        assert_eq!(owned.message.as_ptr(), allocation);
    }
}
