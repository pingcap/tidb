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

//! Statement-to-coprocessor flag synthesis from `stmtctx.go`.
//!
//! This leaf owns the dependency-closed bit mapping used by
//! `StatementContext.PushDownFlags` and
//! `PushDownFlagsWithTypeFlagsAndErrLevels`: conversion flags and the
//! divided-by-zero level become the source TiKV request bits, then statement
//! kind and execution-mode bits are composed with the source precedence. It
//! also owns the inverse direction, `InitFromPBFlagAndTz`'s decoding of the
//! same bits back into statement state ([`init_from_pb_flags`]). It does not
//! own a live `StatementContext`, parse SQL, construct a request, or execute
//! anything in TiKV.

use tidb_datatype::{ConversionFlags, DEFAULT_STATEMENT_FLAGS};

use tidb_errctx::{resolve_err_level, ErrGroup, Level, LevelMap};
use tidb_model::flags::{
    FLAG_DIVIDED_BY_ZERO_AS_WARNING, FLAG_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION,
    FLAG_IGNORE_TRUNCATE, FLAG_IGNORE_ZERO_IN_DATE, FLAG_IN_INSERT_STMT, FLAG_IN_LOAD_DATA_STMT,
    FLAG_IN_RESTRICTED_SQL, FLAG_IN_SELECT_STMT, FLAG_IN_UPDATE_OR_DELETE_STMT,
    FLAG_OVERFLOW_AS_WARNING, FLAG_TRUNCATE_AS_WARNING,
};


/// Which of Go's mutually exclusive `StatementContext` statement-kind
/// booleans this statement sets (`InInsertStmt`, `InUpdateStmt`/
/// `InDeleteStmt`, `InSelectStmt`, `InLoadDataStmt`).
///
/// Go keeps four independent flags and `PushDownFlags` reads them in a fixed
/// precedence; `ResetContextOfStmt` only ever sets one, so one value says the
/// same thing without the unreachable combinations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StatementClass {
    /// A statement whose `ResetContextOfStmt` arm sets no kind flag -- `SHOW`,
    /// `SET`, DDL, and the `default` arm.
    #[default]
    Other,
    /// A write's context before its own arm names it, and `CREATE TABLE` /
    /// `ALTER TABLE`: no kind bit, and zero dates follow the SQL mode.
    Write,
    /// `*ast.InsertStmt`, including `INSERT ... SELECT` and `REPLACE`.
    Insert,
    /// `*ast.UpdateStmt`.
    Update,
    /// `*ast.DeleteStmt`: shares UPDATE's TiKV bit, but not all type flags.
    Delete,
    /// `*ast.SelectStmt` and `*ast.SetOprStmt`.
    Select,
    /// `*ast.LoadDataStmt`.
    LoadData,
}

impl StatementClass {
    /// Go `InInsertStmt || InUpdateStmt || InDeleteStmt`.
    #[must_use]
    pub fn is_dml(self) -> bool {
        matches!(self, Self::Insert | Self::Update | Self::Delete)
    }
}

/// Dependency-closed input to [`push_down_flags`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PushDownFlagsInput {
    /// Conversion behavior selected by the statement type context.
    pub type_flags: ConversionFlags,
    /// Source error levels; only the divided-by-zero group is inspected.
    pub err_levels: LevelMap,
    /// Which statement-kind flag is set.
    pub statement_class: StatementClass,
    /// Whether this is a `LOAD DATA` execution.
    pub in_load_data_stmt: bool,
    /// Whether this is restricted SQL.
    pub in_restricted_sql: bool,
    /// Go master `sc.EnableTiKVShortCircuitExpression`.
    pub enable_tikv_short_circuit_expression: bool,
}

/// Converts source type flags and error levels to TiKV request bits.
///
/// Ignore-truncation wins over truncation-as-warning. The latter also emits
/// the source overflow-as-warning compatibility bit. Any divided-by-zero
/// level other than [`Level::Error`] emits the warning bit.
#[must_use]
pub fn push_down_flags_with_type_flags_and_err_levels(
    type_flags: ConversionFlags,
    err_levels: LevelMap,
) -> u64 {
    let mut flags = 0;
    if type_flags.ignore_truncate_err() {
        flags |= FLAG_IGNORE_TRUNCATE;
    } else if type_flags.truncate_as_warning() {
        flags |= FLAG_TRUNCATE_AS_WARNING | FLAG_OVERFLOW_AS_WARNING;
    }
    if type_flags.ignore_zero_in_date_err() {
        flags |= FLAG_IGNORE_ZERO_IN_DATE;
    }
    if err_levels[ErrGroup::DividedByZero] != Level::Error {
        flags |= FLAG_DIVIDED_BY_ZERO_AS_WARNING;
    }
    flags
}

/// Synthesizes the source `StatementContext.PushDownFlags` bitfield.
#[must_use]
pub fn push_down_flags(input: PushDownFlagsInput) -> u64 {
    let mut flags =
        push_down_flags_with_type_flags_and_err_levels(input.type_flags, input.err_levels);
    if input.enable_tikv_short_circuit_expression {
        flags |= FLAG_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION;
    }
    flags |= match input.statement_class {
        StatementClass::Insert => FLAG_IN_INSERT_STMT,
        StatementClass::Update | StatementClass::Delete => FLAG_IN_UPDATE_OR_DELETE_STMT,
        StatementClass::Select => FLAG_IN_SELECT_STMT,
        StatementClass::Other | StatementClass::Write | StatementClass::LoadData => 0,
    };
    if input.in_load_data_stmt {
        flags |= FLAG_IN_LOAD_DATA_STMT;
    }
    if input.in_restricted_sql {
        flags |= FLAG_IN_RESTRICTED_SQL;
    }
    flags
}

/// Statement state reconstructed from TiKV request bits by the source
/// `StatementContext.InitFromPBFlagAndTz`
/// (`pkg/sessionctx/stmtctx/stmtctx.go:1291-1307`), the inverse direction of
/// [`push_down_flags`]. The `*time.Location` half of the Go method is a
/// plain store on the statement context and stays with the context owner;
/// this leaf owns only the flag mapping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PbInitializedStatement {
    /// Go `sc.InInsertStmt`, from `FlagInInsertStmt`.
    pub in_insert_stmt: bool,
    /// Go `sc.InSelectStmt`, from `FlagInSelectStmt`.
    pub in_select_stmt: bool,
    /// Go `sc.InDeleteStmt`: the shared UPDATE-or-DELETE bit lands on the
    /// DELETE boolean, exactly as in the source.
    pub in_delete_stmt: bool,
    /// Go `sc.SetErrLevels(levels)`: the caller's levels with only the
    /// divided-by-zero group resolved from `FlagDividedByZeroAsWarning`.
    pub err_levels: LevelMap,
    /// Go `sc.SetTypeFlags(...)`: `DefaultStmtFlags` plus the three
    /// truncation/zero-date bits, with negative-to-unsigned allowed for
    /// everything but INSERT.
    pub type_flags: ConversionFlags,
    /// Go master `sc.EnableTiKVShortCircuitExpression`, from
    /// `FlagEnableTiKVShortCircuitExpression`.
    pub enable_tikv_short_circuit_expression: bool,
}

impl PbInitializedStatement {
    /// The [`StatementClass`] the reconstructed booleans produce back in
    /// [`push_down_flags`], with the source else-if precedence
    /// (INSERT, then UPDATE/DELETE, then SELECT).
    #[must_use]
    pub const fn statement_class(&self) -> StatementClass {
        if self.in_insert_stmt {
            StatementClass::Insert
        } else if self.in_delete_stmt {
            StatementClass::Delete
        } else if self.in_select_stmt {
            StatementClass::Select
        } else {
            StatementClass::Other
        }
    }
}

/// The flag half of the source `InitFromPBFlagAndTz`
/// (`pkg/sessionctx/stmtctx/stmtctx.go:1291-1307`): decodes a
/// `tipb.SelectRequest.Flags` bitfield into statement booleans, the
/// divided-by-zero error level, and statement type flags.
///
/// `err_levels` plays Go's `sc.ErrLevels()`: every group except
/// divided-by-zero passes through unchanged. `FlagInLoadDataStmt` and
/// `FlagInRestrictedSQL` are not read, matching the source.
#[must_use]
pub fn init_from_pb_flags(flags: u64, err_levels: LevelMap) -> PbInitializedStatement {
    let in_insert_stmt = (flags & FLAG_IN_INSERT_STMT) > 0;
    let in_select_stmt = (flags & FLAG_IN_SELECT_STMT) > 0;
    let in_delete_stmt = (flags & FLAG_IN_UPDATE_OR_DELETE_STMT) > 0;
    let err_levels = err_levels.with_err_group_level(
        ErrGroup::DividedByZero,
        resolve_err_level(false, (flags & FLAG_DIVIDED_BY_ZERO_AS_WARNING) > 0),
    );
    PbInitializedStatement {
        in_insert_stmt,
        in_select_stmt,
        in_delete_stmt,
        err_levels,
        type_flags: DEFAULT_STATEMENT_FLAGS
            .with_ignore_truncate_err((flags & FLAG_IGNORE_TRUNCATE) > 0)
            .with_truncate_as_warning((flags & FLAG_TRUNCATE_AS_WARNING) > 0)
            .with_ignore_zero_in_date_err((flags & FLAG_IGNORE_ZERO_IN_DATE) > 0)
            .with_allow_negative_to_unsigned(!in_insert_stmt),
        enable_tikv_short_circuit_expression: (flags & FLAG_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION) > 0,
    }
}
