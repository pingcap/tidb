// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");

//! Go `pkg/parser/mysql/error.go` and its tables.

#[path = "errcode_generated.rs"]
pub mod errcode;
#[path = "errname_generated.rs"]
pub mod errname;
mod error;
mod state_generated;

pub use error::{
    format_template, redaction_mode, set_redaction_mode, FormatArg,
    RedactionMode, SqlError, ERR_BAD_CONN, ERR_MALFORM_PACKET,
};
pub use state_generated::MYSQL_STATE;

/// Go `DefaultMySQLState`: the SQLSTATE of a code without one of its own.
pub const DEFAULT_MYSQL_STATE: &str = "HY000";

/// Go `ErrMessage`: a message template and its zero-based sensitive arguments.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ErrMessage {
    /// Go `fmt` template stored by the source catalog.
    pub raw: &'static str,
    /// Argument positions passed to `errors.RedactErrorArg`.
    pub redact_arg_pos: &'static [usize],
}

/// Go `Message`.
#[must_use]
pub const fn message(raw: &'static str, redact_arg_pos: &'static [usize]) -> ErrMessage {
    ErrMessage { raw, redact_arg_pos }
}

/// The value of `code` in a table sorted by code.
#[must_use]
pub fn find_by_code<T>(table: &'static [(u16, T)], code: u16) -> Option<&'static T> {
    let index = table.binary_search_by_key(&code, |(code, _)| *code).ok()?;
    Some(&table[index].1)
}

/// Go `MySQLErrName[code]`.
#[must_use]
pub fn message_by_code(code: u16) -> Option<&'static ErrMessage> {
    find_by_code(errname::MYSQL_ERR_NAME, code)
}

/// Go `MySQLState[code]`, or `DefaultMySQLState`.
#[must_use]
pub fn mysql_state(code: u16) -> &'static str {
    find_by_code(MYSQL_STATE, code).copied().unwrap_or(DEFAULT_MYSQL_STATE)
}
