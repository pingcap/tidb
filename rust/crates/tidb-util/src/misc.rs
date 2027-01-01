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

//! Go `pkg/util/misc.go`: the statement-level helpers of the root `util`
//! package.

use tidb_gocontext::GoContext as _;
use tidb_datatype::DateModes;
use tidb_model::ColumnInfo;

/// Go `errors.Join`: the errors there are, one per line.
pub fn join_errors(errors: impl IntoIterator<Item = String>) -> Option<String> {
    errors.into_iter().reduce(|joined, error| joined + "\n" + &error)
}

/// Go `GetTypeFlagsForInsert` / `ResetUpdateStmtCtx`, in the two bits that
/// decide whether a zero-in or invalid date PARSES at all.
///
/// The `IgnoreZeroInDate` expression is Go's verbatim, and its shape is the
/// point: the zero-in-date is let through unless `NO_ZERO_IN_DATE` **and**
/// `NO_ZERO_DATE` **and** strict mode are all present and
/// `ALLOW_INVALID_DATES` is absent. Any one of those missing and
/// `'2024-00-01'` reaches Go `handleZeroDatetime` as a real value instead of
/// a conversion failure -- which is what makes `NO_ZERO_IN_DATE` alone a
/// warning rather than an error.
#[must_use]
pub fn get_type_flags_for_insert(
    base: tidb_datatype::ConversionFlags,
    modes: DateModes,
    strict: bool,
) -> tidb_datatype::ConversionFlags {
    base.with_ignore_invalid_date_err(modes.allow_invalid_dates)
        .with_ignore_zero_in_date_err(
            !modes.no_zero_in_date || !modes.no_zero_date || !strict || modes.allow_invalid_dates,
        )
}

/// Go `ddl.reorgTypeFlagsWithSQLMode`: the type flags a DDL reorganization
/// decodes old rows and their origin defaults under.
#[must_use]
pub fn reorg_type_flags_with_sql_mode(modes: DateModes, strict: bool) -> tidb_datatype::ConversionFlags {
    tidb_datatype::STRICT_FLAGS
        .with_truncate_as_warning(!strict)
        .with_ignore_invalid_date_err(modes.allow_invalid_dates)
        .with_ignore_zero_in_date_err(!strict || modes.allow_invalid_dates)
        .with_cast_time_to_year_through_concat(true)
}

/// Go `ResetContextOfStmt`'s `SELECT` flags.
#[must_use]
pub fn query_type_flags(modes: DateModes) -> tidb_datatype::ConversionFlags {
    tidb_datatype::DEFAULT_STATEMENT_FLAGS
        .with_truncate_as_warning(true)
        .with_ignore_zero_in_date_err(true)
        .with_ignore_invalid_date_err(modes.allow_invalid_dates)
}

/// Go `ResetContextOfStmt`'s `SHOW` flags.
#[must_use]
pub fn show_type_flags(modes: DateModes) -> tidb_datatype::ConversionFlags {
    tidb_datatype::DEFAULT_STATEMENT_FLAGS
        .with_ignore_truncate_err(true)
        .with_ignore_zero_in_date_err(true)
        .with_ignore_invalid_date_err(modes.allow_invalid_dates)
}

/// Go `SyntaxErrorPrefix`: the common prefix for SQL syntax errors in TiDB.
pub const SYNTAX_ERROR_PREFIX: &str = "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use";

/// Go `SyntaxError` for a parser failure that is not already a
/// `*terror.Error`: `parser.ErrParse.GenWithStackByArgs(SyntaxErrorPrefix,
/// err.Error())`.
pub fn syntax_error(message: impl Into<String>) -> tidb_terror::TerrorError {
    tidb_parser::parser_errors::ERR_PARSE
        .gen_with_stack_by_args(&[SYNTAX_ERROR_PREFIX.into(), message.into().into()])
}

/// Go `util.SequenceTable`: the sequence operations a table object of a
/// `CREATE SEQUENCE` provides, so expression evaluation can drive one without
/// depending on the table layer. `ctx` is Go's session argument; the
/// database and sequence names are what its errors name.
pub trait SequenceTable: std::fmt::Debug + Send + Sync {
    /// Go `GetSequenceID`.
    fn get_sequence_id(&self) -> i64;

    /// Go `GetSequenceNextVal`.
    fn get_sequence_next_val(
        &self,
        ctx: &dyn std::any::Any,
        db_name: &str,
        seq_name: &str,
    ) -> Result<i64, tidb_terror::TerrorError>;

    /// Go `SetSequenceVal`: the value set, and whether the counter was
    /// already at or past `new_val` (Go's `alreadySatisfied`, nothing set).
    fn set_sequence_val(
        &self,
        ctx: &dyn std::any::Any,
        new_val: i64,
        db_name: &str,
        seq_name: &str,
    ) -> Result<(i64, bool), tidb_terror::TerrorError>;
}

/// Go `util.GetSequenceByName` over a statement's infoschema: the
/// sequences its `NEXTVAL` / `LASTVAL` / `SETVAL` resolve by name.
pub trait SequenceSchema: std::fmt::Debug + Send + Sync {
    /// The session's current database as the session holds it: the schema
    /// of a bare name, lowercased where a name is resolved (Go
    /// `strings.ToLower(ctx.CurrentDB())` in the sequence builtins).
    fn current_db(&self) -> &str;

    /// Go `infoschema.GetSequenceByName`: the sequence `schema.sequence`
    /// names, or the infoschema's error for a missing object or an object
    /// that is not a sequence.
    fn get_sequence_by_name(
        &self,
        schema: &str,
        sequence: &str,
    ) -> Result<&dyn SequenceTable, tidb_terror::TerrorError>;
}

/// Name-path helpers over any sequence schema; generic over the path's part
/// type, so they live on the trait object rather than in the trait.
impl dyn SequenceSchema + '_ {
    /// The `(database, name)` a one- or two-part sequence path names.
    pub fn schema_and_name<'a, S: AsRef<str>>(&'a self, path: &'a [S]) -> Option<(&'a str, &'a str)> {
        match path {
            [name] => Some((self.current_db(), name.as_ref())),
            [database, name] => Some((database.as_ref(), name.as_ref())),
            _ => None,
        }
    }

    /// The `(database, name)` the lookup and its errors name for `path`: the
    /// database in lower case and the name as written.
    pub fn key<S: AsRef<str>>(&self, path: &[S]) -> (String, String) {
        use tidb_hack::GoToLower;
        match path {
            [name] => (self.current_db().go_to_lower(), name.as_ref().to_owned()),
            [database, name] => (database.go_to_lower(), name.as_ref().to_owned()),
            [] => (String::new(), String::new()),
            [leading @ .., name] => (
                leading
                    .iter()
                    .map(|part| part.go_to_lower())
                    .collect::<Vec<_>>()
                    .join("."),
                name.as_ref().to_owned(),
            ),
        }
    }
}

/// The sequences of a context with no infoschema: none, so every name is
/// Go's `infoschema.ErrTableNotExists` (`ClassSchema.NewStd(ErrNoSuchTable)`).
#[derive(Debug)]
pub struct NoSequences;

impl SequenceSchema for NoSequences {
    fn current_db(&self) -> &str {
        ""
    }

    fn get_sequence_by_name(
        &self,
        schema: &str,
        sequence: &str,
    ) -> Result<&dyn SequenceTable, tidb_terror::TerrorError> {
        Err(tidb_dbterror::catalog_support::std_err(
            tidb_dbterror::catalog_support::Class::Schema,
            tidb_errno::errcode::ErrNoSuchTable,
        )
        .gen_with_stack_by_args(&[schema.into(), sequence.into()]))
    }
}

/// Go `GetLocalIP`: the first global-unicast address among the host's
/// interface addresses (`net.InterfaceAddrs`), or `""` when there is none.
#[must_use]
pub fn get_local_ip() -> String {
    let Ok(addresses) = nix::ifaddrs::getifaddrs() else {
        return String::new();
    };
    for interface in addresses {
        let Some(address) = interface.address.as_ref() else {
            continue;
        };
        let ip = if let Some(v4) = address.as_sockaddr_in() {
            std::net::IpAddr::V4(v4.ip())
        } else if let Some(v6) = address.as_sockaddr_in6() {
            std::net::IpAddr::V6(v6.ip())
        } else {
            continue;
        };
        if is_global_unicast(ip) {
            return ip.to_string();
        }
    }
    String::new()
}

/// Go `net.IP.IsGlobalUnicast`: neither the IPv4 limited broadcast address,
/// unspecified, loopback, multicast nor link-local unicast. Private ranges
/// are global unicast.
#[must_use]
pub fn is_global_unicast(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(v4) => {
            v4 != std::net::Ipv4Addr::BROADCAST
                && !v4.is_unspecified()
                && !v4.is_loopback()
                && !v4.is_multicast()
                && !v4.is_link_local()
        }
        std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => is_global_unicast(std::net::IpAddr::V4(v4)),
            None => {
                !v6.is_unspecified()
                    && !v6.is_loopback()
                    && !v6.is_multicast()
                    && (v6.segments()[0] & 0xffc0) != 0xfe80
            }
        },
    }
}

/// Go `ReadLine`: one line without its `\n` or `\r\n`; `None` is Go's
/// `io.EOF`.
///
/// # Errors
/// The read failed, or the line is longer than `max_line_size`.
pub fn read_line<R: std::io::BufRead + ?Sized>(reader: &mut R, max_line_size: usize) -> Result<Option<Vec<u8>>, String> {
    let mut line = Vec::new();
    // The two bytes of a line end and one byte that is too many.
    let limit = max_line_size as u64 + 3;
    let read = std::io::BufRead::read_until(&mut std::io::Read::take(&mut *reader, limit), b'\n', &mut line)
        .map_err(|error| error.to_string())?;
    if read == 0 {
        return Ok(None);
    }
    if line.last() == Some(&b'\n') {
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
    }
    if line.len() > max_line_size {
        return Err(format!("single line length exceeds limit: {max_line_size}"));
    }
    Ok(Some(line))
}

/// Go `ReadLines`: up to `count` lines; `None` when the input ended before
/// the first.
///
/// # Errors
/// As [`read_line`].
pub fn read_lines<R: std::io::BufRead + ?Sized>(
    reader: &mut R,
    count: usize,
    max_line_size: usize,
) -> Result<Option<Vec<Vec<u8>>>, String> {
    let mut lines = Vec::with_capacity(count);
    for _ in 0..count {
        match read_line(reader, max_line_size)? {
            Some(line) => lines.push(line),
            None if lines.is_empty() => return Ok(None),
            None => break,
        }
    }
    Ok(Some(lines))
}

#[cfg(test)]
mod local_ip_tests {
    use super::is_global_unicast;

    /// Go `net`'s `TestIPAttrs` rows for `IsGlobalUnicast`.
    #[test]
    fn global_unicast_follows_go_net() {
        for (ip, global) in [
            ("0.0.0.0", false),
            ("255.255.255.255", false),
            ("127.0.0.1", false),
            ("10.0.0.1", true),
            ("192.168.1.219", true),
            ("169.254.0.1", false),
            ("224.0.0.1", false),
            ("8.8.8.8", true),
            ("::", false),
            ("::1", false),
            ("fe80::1", false),
            ("ff02::1", false),
            ("2001:db8::1", true),
            ("::ffff:192.168.1.1", true),
            ("::ffff:127.0.0.1", false),
        ] {
            assert_eq!(is_global_unicast(ip.parse().unwrap()), global, "{ip}");
        }
    }
}

/// Go `ColumnsToProto`: the coprocessor descriptors of `columns`, a column
/// marked `PkHandle` when it is the int handle (`pk_is_handle` and a
/// primary-key column) or `_tidb_rowid`.
#[must_use]
pub fn columns_to_proto(
    columns: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
    pk_is_handle: bool,
    for_index: bool,
    is_tiflash_store: bool,
) -> Vec<tidb_proto::tipb::ColumnInfo> {
    columns
        .iter()
        .map(|c| {
            let c = c.read();
            let mut col = column_to_proto(&c, for_index, is_tiflash_store);
            // TODO: Here `PkHandle`'s meaning is changed, we will change it to `IsHandle` when tikv's old select logic
            // is abandoned.
            col.pk_handle = Some(column_is_handle(&c, pk_is_handle));
            col
        })
        .collect()
}

/// Go `ColumnToProto`: converts `model.ColumnInfo` to `tipb.ColumnInfo`.
/// Go reads the collation id from `mysql.CollationNames`; a column's
/// collation is always one TiDB supports, which the collation registry
/// answers alike.
#[must_use]
pub fn column_to_proto(c: &tidb_model::ColumnInfo, for_index: bool, is_tiflash_store: bool) -> tidb_proto::tipb::ColumnInfo {
    let field_type = &c.field_type;
    let code = if for_index {
        field_type.array_element_code()
    } else {
        field_type.code()
    };
    let collation = if for_index && field_type.is_array() {
        // An index reads the element type of a multi-valued column with
        // binary collation, including older metadata with another collation.
        tidb_datatype::collation_name_to_id("binary")
    } else {
        tidb_datatype::collation_to_proto(field_type.collation_name())
    };
    let mut flag = field_type.flags() as i32;
    if is_tiflash_store && c.is_virtual_generated() {
        flag |= tidb_mysql::types::GeneratedColumnFlag as i32;
    }
    tidb_proto::tipb::ColumnInfo {
        column_id: Some(c.id),
        tp: Some(i32::from(code.mysql_type())),
        collation: Some(collation),
        column_len: Some(field_type.flen() as i32),
        decimal: Some(field_type.decimal() as i32),
        flag: Some(flag),
        elems: field_type.with_elems_visible(column_elements_to_proto),
        // gogoproto's non-nullable fields are always sent, zero included.
        pk_handle: Some(false),
        array: Some(false),
        ..tidb_proto::tipb::ColumnInfo::default()
    }
}

fn column_is_handle(column: &ColumnInfo, pk_is_handle: bool) -> bool {
    (pk_is_handle && tidb_mysql::types::has_pri_key_flag(column.field_type.flags() as usize))
        || column.id == tidb_model::column::EXTRA_HANDLE_ID
}

/// Copies the visible ENUM and SET labels into the strings used by TiPB.
#[inline]
pub fn column_elements_to_proto(elements: &[tidb_goruntime::GoString]) -> Vec<String> {
    elements.iter().map(tidb_goruntime::GoString::to_utf8_lossy_go).collect()
}

#[cfg(test)]
mod column_to_proto_tests {
    use tidb_datatype::{set_new_collation_enabled_for_test, FieldType, FieldTypeBuilder, FieldTypeCode};
    use tidb_model::{ColumnInfo, GoShared};
    use tidb_mysql::types::GeneratedColumnFlag;
    use tidb_proto::tipb;

    use super::{column_to_proto, columns_to_proto};

    fn field_type(tp: u8) -> FieldType {
        FieldType::new(FieldTypeCode::from_mysql_type(tp))
    }

    fn column(field_type: FieldType) -> ColumnInfo {
        ColumnInfo { field_type, ..ColumnInfo::default() }
    }

    fn pb(tp: i32, collation: i32, column_len: i32, flag: i32) -> tipb::ColumnInfo {
        tipb::ColumnInfo {
            column_id: Some(0),
            tp: Some(tp),
            collation: Some(collation),
            column_len: Some(column_len),
            decimal: Some(0),
            flag: Some(flag),
            pk_handle: Some(false),
            array: Some(false),
            ..tipb::ColumnInfo::default()
        }
    }

    /// Go `TestColumnToProto` (`pkg/planner/core/plan_to_pb_test.go`).
    #[test]
    fn test_column_to_proto() {
        // Make sure the flag is set in tipb.ColumnInfo
        set_new_collation_enabled_for_test(false);
        let mut tp = field_type(3);
        tp.set_flag(10);
        tp.set_collation_name("utf8_bin");
        let col = column(tp);
        assert_eq!(column_to_proto(&col, false, false), pb(3, 83, 11, 10));

        let cols = vec![GoShared::new(col.clone()), GoShared::new(col.clone())];
        for v in columns_to_proto(&cols, false, false, false) {
            assert_eq!(v.flag, Some(10));
        }
        for v in columns_to_proto(&cols, true, false, false) {
            assert_eq!(v.flag, Some(10));
        }

        // Make sure the collation ID is successfully set.
        let mut tp = field_type(15);
        tp.set_flag(10);
        tp.set_collation_name("latin1_swedish_ci");
        let col1 = column(tp);
        assert_eq!(column_to_proto(&col1, false, false).collation, Some(8));

        set_new_collation_enabled_for_test(true);

        assert_eq!(column_to_proto(&col, false, false), pb(3, -83, 11, 10));
        for v in columns_to_proto(&cols, true, false, false) {
            assert_eq!(v.collation, Some(-83));
        }
        assert_eq!(column_to_proto(&col1, false, false).collation, Some(-8));

        let mut tp = field_type(0xf7);
        tp.set_flag(10);
        tp.set_elems(vec!["a".into(), "b".into()]);
        let col2 = column(tp);
        assert_eq!(column_to_proto(&col2, false, false).elems.len(), 2);

        let tp = FieldTypeBuilder::new()
            .with_code(FieldTypeCode::from_mysql_type(0xfe))
            .charset_set("utf8mb4")
            .collation_set("utf8mb4_bin")
            .flen_set(100)
            .flags_set(10)
            .array(true)
            .build();
        let col3 = column(tp);
        assert_eq!(column_to_proto(&col3, true, false), pb(0xfe, 63, 100, 10));
    }

    #[test]
    fn column_projection_preserves_go_lossy_enum_labels() {
        let field = field_type(247).with_elems([
            "café".as_bytes().to_vec(),
            vec![b'a', 0xe2, 0x82, b'b'],
            vec![],
        ]);
        let projected = column_to_proto(&column(field), false, false);
        assert_eq!(projected.elems, ["café", "a\u{fffd}\u{fffd}b", ""]);

        let mut labels = vec!["界".as_bytes().to_vec(); 32];
        labels[2].clear();
        labels[3] = b"a\0b".to_vec();
        // Consecutive labels must be validated independently even when their
        // adjacent bytes could form a single valid character.
        labels[14] = vec![0xe2, 0x82];
        labels[15] = vec![0xac];
        let field = field_type(247).with_elems(labels);
        let projected = column_to_proto(&column(field), false, false);
        assert_eq!(projected.elems.len(), 32);
        assert_eq!(&projected.elems[..4], ["界", "界", "", "a\0b"]);
        assert_eq!(
            &projected.elems[13..17],
            ["界", "\u{fffd}\u{fffd}", "\u{fffd}", "界"]
        );
    }

    /// Go `TestGeneratedColumnFlagForTiFlash`'s `ColumnToProto` /
    /// `ColumnsToProto` half (issue 59831).
    #[test]
    fn test_generated_column_flag_for_tiflash() {
        set_new_collation_enabled_for_test(false);
        let mut tp = field_type(15);
        tp.set_collation_name("utf8_bin");

        let gen_col = ColumnInfo {
            id: 1,
            generated_expr_string: "lower(c1)".to_owned(),
            generated_stored: false,
            ..column(tp.clone())
        };
        assert!(gen_col.is_virtual_generated());
        let normal_col = ColumnInfo { id: 2, ..column(tp) };

        let gen_flag = GeneratedColumnFlag as i32;

        // When isTiFlashStore=true, GeneratedColumnFlag should be set on virtual generated columns.
        assert_ne!(column_to_proto(&gen_col, false, true).flag.unwrap() & gen_flag, 0);
        assert_eq!(column_to_proto(&gen_col, false, false).flag.unwrap() & gen_flag, 0);
        assert_eq!(column_to_proto(&normal_col, false, true).flag.unwrap() & gen_flag, 0);

        // Test via ColumnsToProto with isTiFlashStore=true.
        let pcs = columns_to_proto(&[GoShared::new(gen_col), GoShared::new(normal_col)], false, false, true);
        assert_ne!(pcs[0].flag.unwrap() & gen_flag, 0);
        assert_eq!(pcs[1].flag.unwrap() & gen_flag, 0);
    }

    /// Go `TestToPB` (`pkg/util/misc_test.go`): `column_id:1 collation:-45
    /// columnLen:-1 decimal:-1`.
    #[test]
    fn test_to_pb() {
        set_new_collation_enabled_for_test(true);
        let mut column = ColumnInfo { id: 1, hidden: true, ..column(field_type(0)) };
        column.field_type.set_collation_name("utf8mb4_general_ci");
        let mut column2 = column.clone();
        column2.field_type.set_collation_name("utf8mb4_bin");

        let expect = tipb::ColumnInfo {
            column_id: Some(1),
            tp: Some(0),
            collation: Some(-45),
            column_len: Some(-1),
            decimal: Some(-1),
            flag: Some(0),
            pk_handle: Some(false),
            array: Some(false),
            ..tipb::ColumnInfo::default()
        };
        assert_eq!(column_to_proto(&column, false, false), expect);
        assert_eq!(columns_to_proto(&[GoShared::new(column), GoShared::new(column2)], false, false, false)[0], expect);
    }
}

/// Go `Recover`, for the `panic` that `catch_unwind` or a join returned:
/// logs it and counts it under `metrics_label`. The caller does what Go's
/// `recoverFn` would.
pub fn recover(metrics_label: &str, func_info: &str, panic: Box<dyn std::any::Any + Send>) {
    let text = tidb_logutil::panic_text(panic.as_ref());
    tidb_logutil::bg_logger().error(
        "panic in the recoverable goroutine",
        &[
            tidb_log::Field::string("label", metrics_label),
            tidb_log::Field::string("funcInfo", func_info),
            tidb_log::Field::string("r", &text),
            tidb_logutil::zap_stack(),
        ],
    );
    tidb_metrics::panic::PANIC_TOTAL.with_label_values(&[metrics_label]).inc();
    if tidb_intest::in_test() && text.contains("assert failed") {
        std::panic::resume_unwind(panic);
    }
}

/// Runs `f` under Go's `defer Recover(metrics_label, func_info, nil, false)`,
/// answering whether it returned.
pub fn with_recover(metrics_label: &str, func_info: &str, f: impl FnOnce()) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .map_err(|panic| recover(metrics_label, func_info, panic))
        .is_ok()
}

/// `f` as a goroutine's body under Go's
/// `defer Recover(metrics_label, func_info, nil, false)`.
pub fn recovered(metrics_label: &'static str, func_info: &'static str, f: impl FnOnce()) -> impl FnOnce() {
    move || {
        with_recover(metrics_label, func_info, f);
    }
}

/// `f` as a goroutine's body under Go's `defer logger.Info(message)`.
pub fn logged_exit(logger: tidb_log::Logger, message: &'static str, f: impl FnOnce()) -> impl FnOnce() {
    struct Exit(tidb_log::Logger, &'static str);
    impl Drop for Exit {
        fn drop(&mut self) {
            self.0.info(self.1, &[]);
        }
    }
    move || {
        let _exit = Exit(logger, message);
        f();
    }
}

/// `f` as a goroutine's body under Go's
/// `defer Recover(metrics_label, func_info, nil, true)`: the server does not
/// work without this goroutine, so its panic ends the process.
pub fn recovered_or_quit(metrics_label: &'static str, func_info: &'static str, f: impl FnOnce()) -> impl FnOnce() {
    move || {
        if !with_recover(metrics_label, func_info, f) {
            // Wait for metrics to be pushed.
            tidb_goruntime::proc::sleep(std::time::Duration::from_secs(15));
            std::process::exit(1);
        }
    }
}

/// Go `DefaultMaxRetries`: the max retry count.
pub const DEFAULT_MAX_RETRIES: usize = 30;
/// Go `RetryInterval`: the retry interval in milliseconds.
pub const RETRY_INTERVAL: u64 = 500;

/// Go `RunWithRetry`: runs `f` up to `retry_cnt` times while it fails with
/// an error it marks retryable, sleeping `backoff * i` milliseconds after the
/// `i`-th failure.
///
/// # Errors
/// `f`'s last error.
pub fn run_with_retry<E: std::fmt::Display + From<tidb_gocontext::CtxError>>(
    retry_cnt: usize,
    backoff: u64,
    f: impl FnMut() -> (bool, Result<(), E>),
) -> Result<(), E> {
    run_with_retry_context(&tidb_gocontext::Context::background(), retry_cnt, backoff, f)
}

/// Go `RunWithRetryContext`: `run_with_retry` that allows cancellation
/// before an attempt and during retry backoff.
///
/// # Errors
/// The context's error once it ends, else `f`'s last error.
pub fn run_with_retry_context<E: std::fmt::Display + From<tidb_gocontext::CtxError>>(
    ctx: &tidb_gocontext::Context,
    retry_cnt: usize,
    backoff: u64,
    mut f: impl FnMut() -> (bool, Result<(), E>),
) -> Result<(), E> {
    let mut result = Ok(());
    for i in 1..=retry_cnt {
        if let Some(error) = ctx.err() {
            return Err(error.into());
        }
        let (retry_able, attempt) = f();
        let err = match attempt {
            Ok(()) => return Ok(()),
            Err(err) if !retry_able => return Err(err),
            Err(err) => err,
        };
        tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.with_label_values(&[&err.to_string()]).inc();
        result = Err(err);
        let sleep_time = std::time::Duration::from_millis(backoff * i as u64);
        tidb_goruntime::select! {
            recv(ctx.done()) -> _ => {
                return Err(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled).into());
            }
            default(sleep_time) => {}
        }
    }
    result
}

#[cfg(test)]
mod run_with_retry_tests {
    use super::{run_with_retry, run_with_retry_context};

    /// Go `TestRunWithRetry`.
    #[test]
    fn test_run_with_retry() {
        // cancellation interrupts backoff
        let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let mut attempts = 0;
        let start = std::time::Instant::now();
        let err = run_with_retry_context(&ctx, 2, 10_000, || {
            attempts += 1;
            cancel.cancel();
            (true, Err::<(), String>("retry".into()))
        });
        assert_eq!(err, Err("context canceled".to_owned()));
        assert_eq!(attempts, 1);
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
        // a canceled context skips the attempt
        let err = run_with_retry_context(&ctx, 2, 1, || -> (bool, Result<(), String>) {
            panic!("canceled retry ran an attempt")
        });
        assert_eq!(err, Err("context canceled".to_owned()));

        // success
        let mut cnt = 0;
        let err = run_with_retry(3, 1, || {
            cnt += 1;
            if cnt < 2 {
                return (true, Err::<(), String>("err".into()));
            }
            (true, Ok(()))
        });
        assert_eq!(err, Ok(()));
        assert_eq!(cnt, 2);

        // retry exceeds
        let mut cnt = 0;
        let err = run_with_retry(3, 1, || {
            cnt += 1;
            if cnt < 4 {
                return (true, Err::<(), String>("err".into()));
            }
            (true, Ok(()))
        });
        assert!(err.is_err());
        assert_eq!(cnt, 3);

        // failed result
        let mut cnt = 0;
        let err = run_with_retry(3, 1, || {
            cnt += 1;
            if cnt < 2 {
                return (false, Err::<(), String>("err".into()));
            }
            (true, Ok(()))
        });
        assert!(err.is_err());
        assert_eq!(cnt, 1);
    }
}

#[cfg(test)]
mod read_line_tests {
    use super::{read_line, read_lines};

    #[test]
    fn lines_end_and_stop_as_in_go() {
        let mut input: &[u8] = b"a\r\n\nb\xff\nlast\r";
        let mut next = || read_line(&mut input, 8).unwrap();
        assert_eq!(next().as_deref(), Some(&b"a"[..]));
        assert_eq!(next().as_deref(), Some(&b""[..]));
        assert_eq!(next().as_deref(), Some(&b"b\xff"[..]));
        assert_eq!(next().as_deref(), Some(&b"last\r"[..]));
        assert_eq!(next(), None);
        let long = |text: &str| read_line(&mut text.as_bytes(), 3);
        assert_eq!(long("abc\r\n").unwrap().as_deref(), Some(&b"abc"[..]));
        assert_eq!(long("abcd\n").unwrap_err(), "single line length exceeds limit: 3");
        assert_eq!(long("abcdefgh").unwrap_err(), "single line length exceeds limit: 3");
    }

    #[test]
    fn a_short_input_yields_the_lines_it_has() {
        let mut input: &[u8] = b"a\nb\nc\n";
        let lines = |list: &[&str]| Some(list.iter().map(|line| line.as_bytes().to_vec()).collect::<Vec<_>>());
        assert_eq!(read_lines(&mut input, 2, 8).unwrap(), lines(&["a", "b"]));
        assert_eq!(read_lines(&mut input, 2, 8).unwrap(), lines(&["c"]));
        assert_eq!(read_lines(&mut input, 2, 8).unwrap(), None);
    }
}
