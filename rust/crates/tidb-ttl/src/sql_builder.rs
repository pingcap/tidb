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

//! Transcreation of Go `pkg/ttl/sqlbuilder/sql.go`: the SQL text TTL sends to
//! scan expired rows and to delete them.

use std::fmt::Write as _;

use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_model::ColumnInfo;
use tidb_parser_format::{RestoreCtx, RestoreFlags, RestoreWriter};
use tidb_sqlescape::escape_string;
use tidb_timer::go_time::GoTime;

pub use crate::cache::table::PhysicalTable;

/// This package's error, standing in for Go's `errors.New`/`errors.Errorf`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlBuilderError(pub String);

impl std::fmt::Display for SqlBuilderError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SqlBuilderError {}

/// The package's `Result` alias.
pub type Result<T> = std::result::Result<T, SqlBuilderError>;

fn error(text: impl Into<String>) -> SqlBuilderError {
    SqlBuilderError(text.into())
}

/// Go's `sqlbuilder` imports `PhysicalTable` from `pkg/ttl/cache`; that package
/// is transcreated in this crate, so the real type is used here rather than a
/// local redeclaration.
impl From<crate::cache::CacheError> for SqlBuilderError {
    fn from(error: crate::cache::CacheError) -> Self {
        Self(error.0)
    }
}

/// Go `writeHex`.
fn write_hex<W: RestoreWriter>(ctx: &mut RestoreCtx<W>, datum: &Datum) {
    let mut text = String::from("x'");
    for byte in datum.go_bytes() {
        let _ = write!(&mut text, "{byte:02x}");
    }
    text.push('\'');
    ctx.write_plain(&text);
}

/// Go `writeDatum`.
///
/// The escaped-string branch is where Go writes raw bytes into a
/// `strings.Builder`. Rust's `RestoreCtx` writes through `std::fmt::Write`, so
/// a value that is not valid UTF-8 after escaping — reachable only for a
/// non-binary `latin1`-style column holding arbitrary bytes — is reported as an
/// error here instead of being emitted verbatim. Every binary-flagged and
/// blob-typed column already takes the hex branch above, so no TTL key column
/// that the scan/delete paths build reaches this case.
fn write_datum<W: RestoreWriter>(
    ctx: &mut RestoreCtx<W>,
    datum: &Datum,
    field_type: &FieldType,
) -> Result<()> {
    if matches!(datum, Datum::Null) {
        ctx.write_keyword("NULL");
        return Ok(());
    }
    match field_type.code().mysql_type() {
        tidb_mysql::TypeBit
        | tidb_mysql::TypeBlob
        | tidb_mysql::TypeLongBlob
        | tidb_mysql::TypeTinyBlob => {
            write_hex(ctx, datum);
            return Ok(());
        }
        tidb_mysql::TypeString
        | tidb_mysql::TypeVarString
        | tidb_mysql::TypeVarchar
        | tidb_mysql::TypeEnum
        | tidb_mysql::TypeSet => {
            if tidb_mysql::has_binary_flag(field_type.flags() as usize) {
                write_hex(ctx, datum);
                return Ok(());
            }
            let escaped = escape_string(datum.go_bytes());
            // Go writes the escaped bytes raw (`d.GetString()` is an
            // arbitrary byte string), so a non-binary string key column with
            // non-UTF-8 data (e.g. latin1) yields non-UTF-8 SQL there. This
            // crate's SQL surface is `&str` end to end, and a lossy
            // conversion would build a DELETE that targets the wrong rows,
            // so the build fails loudly instead.
            let escaped = String::from_utf8(escaped).map_err(|_| {
                error("the datum is not valid UTF-8 after escaping and cannot be written as text")
            })?;
            ctx.write_plain(&format!("'{escaped}'"));
            return Ok(());
        }
        _ => {}
    }
    write_value_expr(ctx, datum, field_type.charset_name())
}

/// Go `ast.NewValueExpr(d.GetValue(), charset, collate).Restore(ctx)`.
///
/// `boundary:` Go builds a `parser_driver.ValueExpr` — an AST node carrying the
/// datum plus the field type `types.DefaultTypeForValue` derives from it — and
/// calls its `Restore`. This workspace's `tidb-ast` has no `ValueExpr` node, so
/// the restore body is transcreated directly from
/// `pkg/types/parser_driver/value_expr.go`. The collation argument is dropped
/// because that `Restore` never reads it, and the boolean-flag branch is
/// dropped because `DefaultTypeForValue` never sets `IsBooleanFlag`.
fn write_value_expr<W: RestoreWriter>(
    ctx: &mut RestoreCtx<W>,
    datum: &Datum,
    charset: &str,
) -> Result<()> {
    match datum {
        Datum::Null => ctx.write_keyword("NULL"),
        Datum::Int(value) => ctx.write_plain(&value.to_string()),
        Datum::UInt(value) => ctx.write_plain(&value.to_string()),
        Datum::Float32(_) | Datum::Real(_) => {
            let restored = datum
                .restore_value_expr()
                .map_err(|restore_error| error(restore_error.to_string()))?;
            let restored = std::str::from_utf8(&restored)
                .map_err(|_| error("value expression restore produced invalid UTF-8"))?;
            ctx.write_plain(restored);
        }
        Datum::String(_) => {
            // Go writes the `_charset` introducer unless the restore flags
            // suppress it.
            if !charset.is_empty() && !ctx.flags.contains(RestoreFlags::STRING_WITHOUT_CHARSET) {
                ctx.write_plain("_");
                ctx.write_keyword(charset);
            }
            let text = datum_utf8(datum)?;
            // Go replaces `\` with `\\` regardless of NO_BACKSLASH_ESCAPES.
            ctx.write_string(&text.replace('\\', "\\\\"));
        }
        Datum::Bytes(_) => {
            let text = datum_utf8(datum)?;
            ctx.write_string(&text);
        }
        Datum::Decimal(value) => ctx.write_plain(&value.to_string()),
        Datum::Time(value) => ctx.write_plain(&format!("'{value}'")),
        Datum::Duration(value) => ctx.write_plain(&format!("'{value}'")),
        // BinaryLiteral/Bit/Enum/Set never reach Go's ValueExpr.Restore
        // either: `writeDatum` routes bit/blob/binary-string columns to the
        // hex branch above before an AST value expression is built, so this
        // arm is unreachable through the same routing.
        Datum::BinaryLiteral(_)
        | Datum::Bit(_)
        | Datum::Enum(_, _)
        | Datum::Set(_, _)
        | Datum::Json(_)
        | Datum::Raw(_)
        | Datum::VectorFloat32(_)
        | Datum::MinNotNull
        | Datum::MaxValue => return Err(error("Not implemented")),
    }
    Ok(())
}

fn datum_utf8(datum: &Datum) -> Result<String> {
    String::from_utf8(datum.go_bytes().to_vec())
        .map_err(|_| error("the datum is not valid UTF-8 and cannot be written as text"))
}

/// Go `FormatSQLDatum`.
pub fn format_sql_datum(datum: &Datum, field_type: &FieldType) -> Result<String> {
    let mut ctx = RestoreCtx::new(RestoreFlags::DEFAULT, String::new());
    write_datum(&mut ctx, datum, field_type)?;
    Ok(ctx.into_inner())
}

/// Go's unexported `sqlBuilderState`. Go prefixes every constant with `write`
/// (`writeBegin`, `writeSelOrDel`, ...); the prefix is dropped here because the
/// enum name already carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlBuilderState {
    Begin,
    SelOrDel,
    Where,
    OrderBy,
    Limit,
    Done,
}

impl SqlBuilderState {
    /// Go formats the state with `%v` on an untyped `int`-backed constant, so
    /// the error text carries the ordinal.
    fn ordinal(self) -> u8 {
        match self {
            Self::Begin => 0,
            Self::SelOrDel => 1,
            Self::Where => 2,
            Self::OrderBy => 3,
            Self::Limit => 4,
            Self::Done => 5,
        }
    }
}

/// Go `SQLBuilder`: builds SQLs for TTL.
pub struct SqlBuilder {
    tbl: PhysicalTable,
    restore_ctx: RestoreCtx<String>,
    state: SqlBuilderState,

    is_read_only: bool,
    has_write_expire_cond: bool,
}

impl SqlBuilder {
    /// Go `NewSQLBuilder`.
    ///
    /// Go keeps `sb` and a `restoreCtx` pointing into it; Rust's `RestoreCtx`
    /// owns its writer, so the single `String` lives inside the context.
    pub fn new(tbl: &PhysicalTable) -> Self {
        Self {
            tbl: tbl.clone(),
            restore_ctx: RestoreCtx::new(RestoreFlags::DEFAULT, String::new()),
            state: SqlBuilderState::Begin,
            is_read_only: false,
            has_write_expire_cond: false,
        }
    }

    fn invalid_state(&self) -> SqlBuilderError {
        error(format!("invalid state: {}", self.state.ordinal()))
    }

    /// Go `Build`.
    pub fn build(&mut self) -> Result<String> {
        if self.state == SqlBuilderState::Begin {
            return Err(self.invalid_state());
        }

        if !self.is_read_only && !self.has_write_expire_cond {
            // check whether the `timeRow < expire_time` condition has been
            // written to make sure this SQL is safe.
            return Err(error("expire condition not write"));
        }

        if self.state != SqlBuilderState::Done {
            self.state = SqlBuilderState::Done;
        }

        Ok(self.restore_ctx.writer.clone())
    }

    /// Go `WriteSelect`: the table key columns without any condition.
    pub fn write_select(&mut self) -> Result<()> {
        let key_columns = self.tbl.key_columns.clone();
        self.write_select_columns(&key_columns)
    }

    /// Go `writeSelectColumns` (c5c97d97a64).
    fn write_select_columns(&mut self, cols: &[ColumnInfo]) -> Result<()> {
        if cols.is_empty() {
            return Err(error("select columns cannot be empty"));
        }
        if self.state != SqlBuilderState::Begin {
            return Err(self.invalid_state());
        }
        self.restore_ctx
            .write_plain("SELECT LOW_PRIORITY SQL_NO_CACHE ");
        self.write_col_names(cols, false);
        self.restore_ctx.write_plain(" FROM ");
        self.write_tbl_name();
        if let Some(partition) = self.tbl.partition_def.clone() {
            self.restore_ctx.write_plain(" PARTITION(");
            self.restore_ctx.write_name(partition.name.original());
            self.restore_ctx.write_plain(")");
        }
        self.state = SqlBuilderState::SelOrDel;
        self.is_read_only = true;
        Ok(())
    }

    /// Go `writeForceIndex` (c5c97d97a64).
    fn write_force_index(&mut self, index_name: &str) -> Result<()> {
        if self.state != SqlBuilderState::SelOrDel || !self.is_read_only {
            return Err(error(format!(
                "invalid state for FORCE INDEX: {}",
                self.state.ordinal()
            )));
        }
        self.restore_ctx.write_plain(" FORCE INDEX(");
        self.restore_ctx.write_name(index_name);
        self.restore_ctx.write_plain(")");
        Ok(())
    }

    /// Go `writeUseNoIndex` (c5c97d97a64): a primary-key scan reads the table.
    fn write_use_no_index(&mut self) -> Result<()> {
        if self.state != SqlBuilderState::SelOrDel || !self.is_read_only {
            return Err(error(format!(
                "invalid state for USE INDEX: {}",
                self.state.ordinal()
            )));
        }
        self.restore_ctx.write_plain(" USE INDEX ()");
        Ok(())
    }

    /// Go `WriteDelete`.
    pub fn write_delete(&mut self) -> Result<()> {
        if self.state != SqlBuilderState::Begin {
            return Err(self.invalid_state());
        }
        self.restore_ctx.write_plain("DELETE LOW_PRIORITY FROM ");
        self.write_tbl_name();
        if let Some(partition) = self.tbl.partition_def.clone() {
            self.restore_ctx.write_plain(" PARTITION(");
            self.restore_ctx.write_name(partition.name.original());
            self.restore_ctx.write_plain(")");
        }
        self.state = SqlBuilderState::SelOrDel;
        Ok(())
    }

    fn open_condition(&mut self) -> Result<()> {
        match self.state {
            SqlBuilderState::SelOrDel => {
                self.restore_ctx.write_plain(" WHERE ");
                self.state = SqlBuilderState::Where;
                Ok(())
            }
            SqlBuilderState::Where => {
                self.restore_ctx.write_plain(" AND ");
                Ok(())
            }
            _ => Err(self.invalid_state()),
        }
    }

    /// Go `WriteCommonCondition`.
    pub fn write_common_condition(
        &mut self,
        cols: &[ColumnInfo],
        op: &str,
        dp: &[Datum],
    ) -> Result<()> {
        self.open_condition()?;

        self.write_col_names(cols, cols.len() > 1);
        self.restore_ctx.write_plain(" ");
        self.restore_ctx.write_plain(op);
        self.restore_ctx.write_plain(" ");
        self.write_data_point(cols, dp)
    }

    /// Go `WriteExpireCondition`.
    pub fn write_expire_condition(&mut self, expire: &GoTime) -> Result<()> {
        self.open_condition()?;

        let time_column = self.tbl.time_column_ref()?.clone();
        self.write_col_names(std::slice::from_ref(&time_column), false);
        self.restore_ctx.write_plain(" < ");
        if time_column.field_type.code() == FieldTypeCode::Timestamp {
            // TTL worker sessions execute in UTC. For TIMESTAMP, the expiration
            // frontier is an instant, so FROM_UNIXTIME preserves that exact instant.
            self.restore_ctx.write_plain("FROM_UNIXTIME(");
            self.restore_ctx.write_plain(&expire.unix().to_string());
            self.restore_ctx.write_plain(")");
        } else {
            // DATE and DATETIME have wall-clock semantics. expire is normalized to
            // the global time zone by the scan worker; write that wall-clock value as
            // a DATETIME constant so executing this SQL in UTC does not shift it.
            self.restore_ctx.write_keyword("CAST(");
            self.restore_ctx.write_string(&expire.format_date_time());
            self.restore_ctx.write_keyword(" AS DATETIME)");
        }
        self.has_write_expire_cond = true;
        Ok(())
    }

    /// Go `WriteInCondition`.
    pub fn write_in_condition(&mut self, cols: &[ColumnInfo], dps: &[Vec<Datum>]) -> Result<()> {
        self.open_condition()?;

        self.write_col_names(cols, cols.len() > 1);
        self.restore_ctx.write_plain(" IN ");
        self.restore_ctx.write_plain("(");
        let mut first = true;
        for value in dps {
            if first {
                first = false;
            } else {
                self.restore_ctx.write_plain(", ");
            }
            self.write_data_point(cols, value)?;
        }
        self.restore_ctx.write_plain(")");
        Ok(())
    }

    /// Go `WriteOrderBy`.
    pub fn write_order_by(&mut self, cols: &[ColumnInfo], desc: bool) -> Result<()> {
        if self.state != SqlBuilderState::SelOrDel && self.state != SqlBuilderState::Where {
            return Err(self.invalid_state());
        }
        self.state = SqlBuilderState::OrderBy;
        self.restore_ctx.write_plain(" ORDER BY ");
        self.write_col_names(cols, false);
        if desc {
            self.restore_ctx.write_plain(" DESC");
        } else {
            self.restore_ctx.write_plain(" ASC");
        }
        Ok(())
    }

    /// Go `WriteLimit`.
    pub fn write_limit(&mut self, n: i64) -> Result<()> {
        if self.state != SqlBuilderState::SelOrDel
            && self.state != SqlBuilderState::Where
            && self.state != SqlBuilderState::OrderBy
        {
            return Err(self.invalid_state());
        }
        self.state = SqlBuilderState::Limit;
        self.restore_ctx.write_plain(" LIMIT ");
        self.restore_ctx.write_plain(&n.to_string());
        Ok(())
    }

    /// Go `writeTblName`, which restores an `ast.TableName{Schema, Name}`.
    ///
    /// `boundary:` this workspace's `tidb-ast` has no `TableName` node, so the
    /// two names are written directly — which is exactly what `TableName`'s own
    /// `restoreName` does for a node with no index hints or partition names.
    fn write_tbl_name(&mut self) {
        let schema = self.tbl.schema.original().to_string();
        let name = self.tbl.name_original();
        if !schema.is_empty() {
            self.restore_ctx.write_name(&schema);
            self.restore_ctx.write_plain(".");
        }
        self.restore_ctx.write_name(&name);
    }

    /// Go `writeColName`.
    fn write_col_name(&mut self, col: &ColumnInfo) {
        self.restore_ctx.write_name(col.name.original());
    }

    /// Go `writeColNames`.
    fn write_col_names(&mut self, cols: &[ColumnInfo], write_brackets: bool) {
        if write_brackets {
            self.restore_ctx.write_plain("(");
        }

        let mut first = true;
        for col in cols {
            if first {
                first = false;
            } else {
                self.restore_ctx.write_plain(", ");
            }
            self.write_col_name(col);
        }

        if write_brackets {
            self.restore_ctx.write_plain(")");
        }
    }

    /// Go `writeDataPoint`.
    fn write_data_point(&mut self, cols: &[ColumnInfo], dp: &[Datum]) -> Result<()> {
        let write_brackets = cols.len() > 1;
        if cols.len() != dp.len() {
            return Err(error(format!(
                "col count not match {} != {}",
                cols.len(),
                dp.len()
            )));
        }

        if write_brackets {
            self.restore_ctx.write_plain("(");
        }

        let mut first = true;
        for (index, datum) in dp.iter().enumerate() {
            if first {
                first = false;
            } else {
                self.restore_ctx.write_plain(", ");
            }
            write_datum(&mut self.restore_ctx, datum, &cols[index].field_type)?;
        }

        if write_brackets {
            self.restore_ctx.write_plain(")");
        }

        Ok(())
    }
}

/// Go `ScanQueryGenerator`: generates SQLs for a scan task.
pub struct ScanQueryGenerator {
    tbl: PhysicalTable,
    expire: GoTime,
    key_range_start: Vec<Datum>,
    key_range_end: Vec<Datum>,
    stack: Vec<Vec<Datum>>,
    limit: usize,
    first_build: bool,
    exhausted: bool,
    /// Go `indexPlan` (c5c97d97a64): the index of an index scan.
    index_plan: Option<crate::cache::table::TtlIndexScanPlan>,
}

impl ScanQueryGenerator {
    /// Go `NewScanQueryGenerator`: a primary-key scan.
    pub fn new(
        tbl: &PhysicalTable,
        expire: &GoTime,
        range_start: &[Datum],
        range_end: &[Datum],
    ) -> Result<Self> {
        tbl.validate_key_prefix(range_start)?;
        tbl.validate_key_prefix(range_end)?;
        Self::new_scan_query_generator(tbl, expire, range_start, range_end, None)
    }

    /// Go `NewIndexScanQueryGenerator` (c5c97d97a64): an index scan over
    /// `[range_start, range_end)` of the TTL column.
    pub fn new_index_scan(
        tbl: &PhysicalTable,
        expire: &GoTime,
        range_start: &[Datum],
        range_end: &[Datum],
        index: Option<&tidb_model::GoShared<tidb_model::IndexInfo>>,
    ) -> Result<Self> {
        let Some(index) = index else {
            return Err(error("TTL index is required"));
        };
        if range_start.len() > 1 {
            return Err(error(format!(
                "invalid index scan range start length: {}, expected at most 1",
                range_start.len()
            )));
        }
        if range_end.len() > 1 {
            return Err(error(format!(
                "invalid index scan range end length: {}, expected at most 1",
                range_end.len()
            )));
        }
        Self::new_scan_query_generator(tbl, expire, range_start, range_end, Some(index))
    }

    /// Go `newScanQueryGenerator`.
    fn new_scan_query_generator(
        tbl: &PhysicalTable,
        expire: &GoTime,
        range_start: &[Datum],
        range_end: &[Datum],
        index: Option<&tidb_model::GoShared<tidb_model::IndexInfo>>,
    ) -> Result<Self> {
        let index_plan = index
            .map(|index| tbl.build_ttl_index_scan_plan(index))
            .transpose()?;
        Ok(Self {
            tbl: tbl.clone(),
            expire: expire.clone(),
            key_range_start: range_start.to_vec(),
            key_range_end: range_end.to_vec(),
            stack: Vec::new(),
            limit: 0,
            first_build: true,
            exhausted: false,
            index_plan,
        })
    }

    /// Go `NextSQL`.
    pub fn next_sql(
        &mut self,
        continue_from_result: &[Vec<Datum>],
        next_limit: i64,
    ) -> Result<String> {
        if self.exhausted {
            return Err(error("generator is exhausted"));
        }

        if next_limit <= 0 {
            return Err(error(format!("invalid limit '{next_limit}'")));
        }

        if continue_from_result.len() >= self.limit {
            let continue_from_key = continue_from_result
                .last()
                .map(|row| self.order_key(row).to_vec());
            self.set_stack(continue_from_key.as_deref())?;
        } else {
            self.stack.pop();
            if self.stack.is_empty() {
                self.exhausted = true;
            }
        }
        self.limit = next_limit as usize;
        let sql = self.build_sql();
        self.first_build = false;
        sql
    }

    /// Go `orderColumns`.
    fn order_columns(&self) -> &[ColumnInfo] {
        match &self.index_plan {
            Some(plan) => &plan.order_columns,
            None => &self.tbl.key_columns,
        }
    }

    /// Go `orderKey`.
    fn order_key<'a>(&self, row: &'a [Datum]) -> &'a [Datum] {
        match &self.index_plan {
            Some(plan) => plan.order_key(row),
            None => row,
        }
    }

    /// Go `IsExhausted`.
    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Go `setStack`. Go's nil `key` selects the range start, while a non-nil
    /// empty key clears the stack without resetting it.
    fn set_stack(&mut self, key: Option<&[Datum]>) -> Result<()> {
        let key = key.map_or_else(|| self.key_range_start.clone(), <[Datum]>::to_vec);

        if key.is_empty() {
            self.stack.clear();
            return Ok(());
        }

        let max_len = self.order_columns().len();
        if key.len() > max_len {
            return Err(error(format!(
                "invalid pagination key length: {}, expected at most {max_len}",
                key.len()
            )));
        }

        self.stack = (0..key.len()).map(|i| key[..=i].to_vec()).collect();
        Ok(())
    }

    /// Go `buildSQL`.
    fn build_sql(&mut self) -> Result<String> {
        if self.limit == 0 {
            return Err(error("invalid limit '0'"));
        }

        if self.exhausted {
            return Ok(String::new());
        }

        let mut builder = SqlBuilder::new(&self.tbl);
        if self.index_plan.is_some() {
            return self.build_sql_for_index(&mut builder);
        }
        self.build_sql_for_pk(&mut builder)
    }

    /// Go `writeStackConditions`: one ordered range for the top cursor
    /// prefix. For cursor (a, b, c) the stack levels give `a = ? AND b = ?
    /// AND c > ?`, `a = ? AND b > ?` and `a > ?`. NULL sorts first in TiDB's
    /// ascending index order: a NULL in the fixed prefix uses `IS NULL`, and
    /// advancing past a NULL frontier uses `IS NOT NULL`.
    fn write_stack_conditions(&self, builder: &mut SqlBuilder, cols: &[ColumnInfo]) -> Result<()> {
        let Some(key) = self.stack.last() else {
            return Ok(());
        };
        for (i, datum) in key.iter().enumerate() {
            let col = &cols[i..=i];
            let val = std::slice::from_ref(datum);
            let is_null = matches!(datum, Datum::Null);
            if i < key.len() - 1 {
                builder.write_common_condition(col, if is_null { "IS" } else { "=" }, val)?;
                continue;
            }
            if is_null {
                // An inclusive lower bound at NULL includes every value at this
                // prefix, so it needs no condition on the frontier column.
                if self.first_build {
                    continue;
                }
                builder.write_common_condition(col, "IS NOT", val)?;
                continue;
            }
            builder.write_common_condition(col, if self.first_build { ">=" } else { ">" }, val)?;
        }
        Ok(())
    }

    /// Go `buildSQLForPK`.
    fn build_sql_for_pk(&self, builder: &mut SqlBuilder) -> Result<String> {
        builder.write_select()?;
        builder.write_use_no_index()?;
        self.write_stack_conditions(builder, &self.tbl.key_columns)?;

        if !self.key_range_end.is_empty() {
            let cols = self.tbl.key_columns[0..self.key_range_end.len()].to_vec();
            builder.write_common_condition(&cols, "<", &self.key_range_end)?;
        }

        builder.write_expire_condition(&self.expire)?;
        builder.write_order_by(&self.tbl.key_columns, false)?;
        builder.write_limit(self.limit as i64)?;
        builder.build()
    }

    /// Go `buildSQLForIndex` (c5c97d97a64).
    fn build_sql_for_index(&self, builder: &mut SqlBuilder) -> Result<String> {
        let plan = self
            .index_plan
            .as_ref()
            .expect("an index scan has its plan");
        builder.write_select_columns(&plan.scan_columns)?;
        builder.write_force_index(plan.index.read().name.original())?;
        self.write_stack_conditions(builder, &plan.order_columns)?;

        if !self.key_range_end.is_empty() {
            let time_column = self
                .tbl
                .time_column
                .clone()
                .expect("an index scan plan has the TTL column");
            builder.write_common_condition(&[time_column], "<", &self.key_range_end)?;
        }

        builder.write_expire_condition(&self.expire)?;
        builder.write_order_by(&plan.order_columns, false)?;
        builder.write_limit(self.limit as i64)?;
        builder.build()
    }

    /// Go `ScanColumnTypes`: the SQL result types of this generator.
    #[must_use]
    pub fn scan_column_types(&self) -> &[FieldType] {
        match &self.index_plan {
            Some(plan) => &plan.scan_column_types,
            None => &self.tbl.key_column_types,
        }
    }

    /// Go `TableKey`: the table key of a scan result row.
    #[must_use]
    pub fn table_key(&self, row: &[Datum]) -> Vec<Datum> {
        match &self.index_plan {
            Some(plan) => plan.table_key(row),
            None => row[..self.tbl.key_columns.len()].to_vec(),
        }
    }
}

/// Go `BuildDeleteSQL`.
pub fn build_delete_sql(
    tbl: &PhysicalTable,
    rows: &[Vec<Datum>],
    expire: &GoTime,
) -> Result<String> {
    if rows.is_empty() {
        return Err(error("Cannot build delete SQL with empty rows"));
    }

    let mut builder = SqlBuilder::new(tbl);
    builder.write_delete()?;
    builder.write_in_condition(&tbl.key_columns, rows)?;
    builder.write_expire_condition(expire)?;
    builder.write_limit(rows.len() as i64)?;
    builder.build()
}
