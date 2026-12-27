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

//! Go `LOAD DATA`: the executor builder's checks and `NewLoadDataWorker`
//! (`pkg/executor/load_data.go`), the parts of
//! `pkg/executor/importer/import.go` it uses (`NewPlanFromLoadDataPlan`,
//! `checkFieldParams`, the field mappings and insert columns,
//! `generateCSVConfig`, `HandleSkipNRows`), and the encode/commit loop.
//!
//! [`prepare_load_data`] is everything Go decides before `LoadDataExec.Open`
//! asks the client for its file; [`run_load_data`] is `Next` over the
//! file's bytes. Rows are written by the INSERT executor
//! ([`crate::driver::check_and_insert_one_batch`]), in Go's batches of 1000, inside
//! the statement's own transaction.

use std::io::Read;

use tidb_ast::{ColumnOrUserVar, LoadDataOnDuplicate, LoadDataStmt};
use tidb_datatype::Datum;
use tidb_log::{Field, Value};

use crate::{SessionExtendedInfoSchema, DriverError, TableEntry};
use tidb_lightning_mydump::{parse_compression_on_file_extension, Compression};
use tidb_lightning_mydump::{CharsetConvertor, CsvConfig, CsvError, CsvParser};
use tidb_hack::GoCaseCompare;
use tidb_hack::GoToLower;
use tidb_privilege::PrivilegeTypeExt;

/// Go `maxRowsInBatch` for LOAD DATA's `InsertValues`.
const MAX_ROWS_IN_BATCH: usize = 1000;

/// Session state Go's LOAD DATA reads.
#[derive(Clone, Debug)]
pub struct LoadDataEnv {
    /// `character_set_database`, the default `CHARACTER SET`.
    pub charset_database: String,
    /// Whether the SQL mode is strict.
    pub strict_sql_mode: bool,
    /// Go `SessionVars.AllowWriteRowID`.
    pub allow_write_row_id: bool,
    /// The session's materialized view maintenance state.
    pub mview_session_vars: tidb_planner::util::MViewSessionVars,
}

/// One input field's destination (Go `importer.FieldMapping`).
#[derive(Clone, Debug)]
enum FieldMapping {
    Column {
        /// The column's offset in the table's columns.
        offset: usize,
    },
    UserVar(String),
}

/// What Go's planner and executor builder settled for one `LOAD DATA`.
#[derive(Clone, Debug)]
pub struct PreparedLoadData {
    database: String,
    table: String,
    path: String,
    local: bool,
    on_duplicate: LoadDataOnDuplicate,
    restrictive: bool,
    charset: Option<String>,
    csv: CsvConfig,
    ignore_lines: u64,
    field_mappings: Vec<FieldMapping>,
    insert_columns: Vec<String>,
    assignments: Vec<tidb_ast::Assignment>,
}

impl PreparedLoadData {
    /// The `INFILE` path the client is asked for.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }
}

fn wrong_format_config_by_args(detail: &str) -> DriverError {
    // `ErrLoadDataWrongFormatConfig`'s message is empty, so Go's
    // `GenWithStackByArgs` renders its argument as an extra.
    DriverError::from(
        (&tidb_exeerrors::ERR_LOAD_DATA_WRONG_FORMAT_CONFIG)
            .gen_with_stack(format!("%!(EXTRA string={detail})")),
    )
}

fn wrong_format_config(detail: String) -> DriverError {
    DriverError::from(
        (&tidb_exeerrors::ERR_LOAD_DATA_WRONG_FORMAT_CONFIG)
            .gen_with_stack(detail),
    )
}

fn plain_error(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(crate::MysqlError::unknown(message.into()))
}

/// Go `buildLoadData`, `executorBuilder.buildLoadData` and
/// `NewLoadDataWorker`, up to the point `LoadDataExec.Open` requests the
/// file. `check_privileges` is the planner's visit-info check, run after the
/// table resolves and before the executor builder's own checks.
pub fn build_load_data(
    load: &LoadDataStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    env: &LoadDataEnv,
    check_privileges: impl FnOnce(&str, &str) -> Result<(), DriverError>,
) -> Result<PreparedLoadData, DriverError> {
    let (database, name) = match load.table.as_slice() {
        [database, name] => (database.to_string(), name.to_string()),
        [_] if current_db.is_empty() => {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ));
        }
        [name] => (current_db.to_owned(), name.to_string()),
        _ => return Err(DriverError::unsupported("LOAD DATA names a table path")),
    };
    let Some(entry) = catalog.table_in(&database, &name) else {
        return Err(DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&name).into()]),
        ));
    };
    // Go master `buildLoadData`: the plan's guard, before its visit infos.
    if let TableEntry::Kv(table) = entry {
        let info = table.meta();
        let info = info.read();
        tidb_planner::util::check_mview_updatable(&env.mview_session_vars, &info, info.name.original(), "LOAD")
            .map_err(crate::driver::planner_error_to_driver)?;
    }
    check_privileges(&database, &name)?;
    let TableEntry::Kv(table) = entry else {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                .gen_with_stack_by_args(&[name.into(), "LOAD".into()]),
        ));
    };

    // Go `NewPlanFromLoadDataPlan`.
    let charset = load
        .charset
        .clone()
        .or_else(|| Some(env.charset_database.clone()));
    let restrictive = env.strict_sql_mode && load.on_duplicate != LoadDataOnDuplicate::Ignore;
    // Go `NewLineFieldsInfo`.
    let tidb_planner::explain::LineFieldsInfo {
        fields_terminated_by,
        fields_enclosed_by,
        fields_escaped_by,
        lines_starting_by,
        lines_terminated_by,
        ..
    } = tidb_planner::explain::new_line_fields_info(Some(&load.fields), Some(&load.lines));
    let mut null_defs: Vec<Vec<u8>> = Vec::new();
    let mut null_value_opt_enclosed = false;
    if let Some(defined) = &load.fields.defined_null_by {
        null_defs.push(tidb_hack::raw_bytes::str_to_bytes(defined).into_owned());
        null_value_opt_enclosed = load.fields.null_optionally_enclosed;
    } else if !fields_enclosed_by.is_empty() {
        null_defs.push(b"NULL".to_vec());
    }
    if !fields_escaped_by.is_empty() {
        null_defs.push(vec![fields_escaped_by[0], b'N']);
    }

    // Go `LoadDataController.checkFieldParams`.
    if load.path.is_empty() {
        return Err(DriverError::from(
            (&tidb_exeerrors::ERR_LOAD_DATA_EMPTY_PATH).gen_with_stack(
                "The value of INFILE must not be empty when LOAD DATA from LOCAL".to_owned(),
            ),
        ));
    }
    if null_value_opt_enclosed && fields_enclosed_by.is_empty() {
        return Err(wrong_format_config_by_args(
            "must specify FIELDS [OPTIONALLY] ENCLOSED BY when use NULL DEFINED BY OPTIONALLY ENCLOSED",
        ));
    }
    if lines_terminated_by.is_empty() {
        return Err(wrong_format_config_by_args("LINES TERMINATED BY is empty"));
    }
    if fields_terminated_by.is_empty() {
        return Err(wrong_format_config_by_args(
            "load data with empty field terminator",
        ));
    }
    if !fields_enclosed_by.is_empty()
        && (fields_enclosed_by.starts_with(&fields_terminated_by)
            || fields_terminated_by.starts_with(&fields_enclosed_by))
    {
        return Err(wrong_format_config_by_args(
            "FIELDS ENCLOSED BY and TERMINATED BY must not be prefix of each other",
        ));
    }

    // Go `buildFieldMappings`: an unknown column maps to nothing here and
    // fails in `buildInsertColumns`.
    let visible = table.visible_columns();
    let find_visible = |wanted: &str| {
        visible
            .iter()
            .find(|(_, column)| column.read().name.original().go_equal_fold(wanted))
    };
    let mut field_mappings = Vec::new();
    let mut column_names: Vec<String> = Vec::new();
    if load.columns_and_user_vars.is_empty() {
        for (offset, column) in &visible {
            field_mappings.push(FieldMapping::Column { offset: *offset });
            column_names.push(column.read().name.original().to_owned());
        }
    } else {
        for item in &load.columns_and_user_vars {
            match item {
                ColumnOrUserVar::Column(path) => {
                    let name = path.last().expect("a column name has a part").as_str();
                    if let Some((offset, _)) = find_visible(name) {
                        field_mappings.push(FieldMapping::Column { offset: *offset });
                    } else {
                        field_mappings.push(FieldMapping::UserVar(String::new()));
                    }
                    column_names.push(name.to_owned());
                }
                ColumnOrUserVar::UserVar(name) => {
                    field_mappings.push(FieldMapping::UserVar(name.clone()));
                }
            }
        }
    }
    // Go `buildInsertColumns`: the SET columns join only when the mapped
    // columns are not already the whole visible table.
    if column_names.len() != visible.len() {
        for assignment in &load.column_assignments {
            column_names.push(assignment.col.last().map(ToString::to_string).unwrap_or_default());
        }
    }
    let pk_is_handle = table.pk_handle_offset().is_some();
    let mut seen: Vec<String> = Vec::with_capacity(column_names.len());
    for name in &column_names {
        // Go `table.FindCols`: `_tidb_rowid` is the extra handle column of a
        // table without an integer primary-key handle.
        let found = find_visible(name)
            .map(|(_, column)| column.read().name.original().to_owned())
            .or_else(|| {
                (!pk_is_handle && name.eq_ignore_ascii_case("_tidb_rowid"))
                    .then(|| "_tidb_rowid".to_owned())
            });
        let Some(found) = found else {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                    tidb_hack::go_to_lower(&name.clone()).into(),
                    ("field list".to_owned()).into(),
                ]),
            ));
        };
        // Go `table.CheckOnce`.
        if seen.iter().any(|earlier| earlier.go_lower_eq(&found)) {
            return Err(DriverError::from(
                (&tidb_table::table_errors::ERR_DUPLICATE_COLUMN)
                    .gen_with_stack(format!("Column '{found}' specified twice")),
            ));
        }
        seen.push(found);
    }

    // Go `generateCSVConfig` for LOAD DATA.
    let csv = CsvConfig {
        fields_terminated_by,
        fields_enclosed_by,
        lines_terminated_by,
        not_null: false,
        field_null_defined_by: null_defs,
        trim_last_empty_field: false,
        fields_escaped_by,
        lines_starting_by,
        allow_empty_line: true,
        quoted_null_is_text: !null_value_opt_enclosed,
        unescaped_quote: true,
        ..CsvConfig::default()
    };
    Ok(PreparedLoadData {
        database,
        table: name,
        path: load.path.clone(),
        local: load.local,
        on_duplicate: load.on_duplicate,
        restrictive,
        charset,
        csv,
        ignore_lines: load.ignore_lines.unwrap_or(0),
        field_mappings,
        insert_columns: seen,
        assignments: load.column_assignments.clone(),
    })
}

/// Go `LoadDataReaderBuilder`: asks the client for its file and reads it from
/// the connection as the client sends it.
pub trait LoadDataReaderBuilder: Send + Sync {
    /// Go `LoadDataReaderBuilder.Build`. A statement that runs again asks for
    /// the file again.
    ///
    /// # Errors
    ///
    /// The connection could not send the request.
    fn build(&self, filepath: &str) -> std::io::Result<Box<dyn std::io::Read + Send>>;
}

/// A client file already in memory.
impl LoadDataReaderBuilder for Vec<u8> {
    fn build(&self, _filepath: &str) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(std::io::Cursor::new(self.clone())))
    }
}

/// Go `clientConn.getDataFromPath`: the whole file.
///
/// # Errors
///
/// The connection's own failure.
pub fn get_data_from_path(builder: &dyn LoadDataReaderBuilder, path: &str) -> std::io::Result<Vec<u8>> {
    let mut data = Vec::new();
    builder.build(path)?.read_to_end(&mut data)?;
    Ok(data)
}

/// Go `SimpleSeekerOnReadCloser`: answers its position, and seeks nowhere.
struct SimpleSeekerOnRead<R> {
    reader: R,
    pos: u64,
}

impl<R: Read> Read for SimpleSeekerOnRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.reader.read(buf)?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl<R> std::io::Seek for SimpleSeekerOnRead<R> {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        if pos == std::io::SeekFrom::Current(0) {
            return Ok(self.pos);
        }
        Err(std::io::Error::other(format!("unsupported seek on SimpleSeekerOnReadCloser: {pos:?}")))
    }
}

/// Go `LoadLocal`'s reader: `ToStorageCompressType` and the decompressing
/// reader over the client's file.
fn decompress_reader(
    path: &str,
    file: Box<dyn Read + Send>,
) -> Result<Box<dyn tidb_lightning_mydump::ReadSeek>, DriverError> {
    // Go's gzip reader reads the header when it is made, so a file that is
    // not compressed fails before the first row.
    fn opened<R: Read + Send + 'static>(reader: R) -> Result<Box<dyn tidb_lightning_mydump::ReadSeek>, DriverError> {
        let mut reader = std::io::BufReader::new(reader);
        std::io::BufRead::fill_buf(&mut reader).map_err(|error| {
            if error.kind() == std::io::ErrorKind::UnexpectedEof {
                plain_error("unexpected EOF")
            } else {
                plain_error(error.to_string())
            }
        })?;
        Ok(Box::new(SimpleSeekerOnRead { reader, pos: 0 }))
    }
    match parse_compression_on_file_extension(path) {
        Compression::None => Ok(Box::new(SimpleSeekerOnRead { reader: file, pos: 0 })),
        Compression::GZ => opened(flate2::read::MultiGzDecoder::new(file)),
        Compression::ZStd => {
            opened(zstd::stream::read::Decoder::new(file).map_err(|error| plain_error(error.to_string()))?)
        }
        Compression::Snappy => opened(snap::read::FrameDecoder::new(file)),
        compression @ (Compression::LZ4 | Compression::XZ | Compression::LZO) => Err(plain_error(format!(
            "compression {} doesn't have related storage compressType",
            compression as u8
        ))),
    }
}

fn read_failure(error: &CsvError) -> DriverError {
    DriverError::from((&tidb_exeerrors::ERR_LOAD_DATA_CANT_READ).gen_with_stack(format!(
            "Failed to read source files. Reason: {error}. Only the following formats delimited text file (csv, tsv), parquet, sql are supported. Please provide the valid source file(s)"
        )))
}

/// Go `LoadDataReaderInfo.Opener`.
type LoadDataReaderOpener<'a> = Box<dyn FnOnce() -> Result<Box<dyn tidb_lightning_mydump::ReadSeek>, DriverError> + 'a>;

/// Where a LOAD DATA reads its rows from (Go `FileLocRef`).
pub enum LoadDataSource<'a> {
    /// Go `FileLocClient`: the file the client sends.
    Client(&'a dyn LoadDataReaderBuilder),
    /// Go `FileLocServerOrRemote`: the files [`load_remote`] found.
    Remote(&'a tidb_executor_importer::LoadDataController),
}

/// Go `LoadDataExec.loadRemote` up to its reader infos: opens the object store of the
/// statement's URL and lists its files. A path on the server is refused.
///
/// # Errors
///
/// When the path is the server's, or the store or its files cannot be read.
pub fn load_remote(
    prepared: &PreparedLoadData,
    catalog: &SessionExtendedInfoSchema,
) -> Result<tidb_executor_importer::LoadDataController, DriverError> {
    let Some(TableEntry::Kv(table)) = catalog.table_in(&prepared.database, &prepared.table) else {
        return Err(DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&prepared.database).into(), (&prepared.table).into()]),
        ));
    };
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let plan = tidb_executor_importer::Plan {
        path: prepared.path.clone(),
        format: "delimited data".to_owned(),
        data_source_type: "file".to_owned(),
        fields_terminated_by: text(&prepared.csv.fields_terminated_by),
        fields_enclosed_by: text(&prepared.csv.fields_enclosed_by),
        lines_terminated_by: text(&prepared.csv.lines_terminated_by),
        ..Default::default()
    };
    let ast_args = tidb_executor_importer::ASTArgs { columns_and_user_vars: Vec::new(), column_assignments: Vec::new() };
    let mut controller = tidb_executor_importer::LoadDataController::new(plan, table.as_ref().clone(), ast_args)?;
    let found = controller.init_data_files(&tidb_gocontext::Context::background());
    if let Err(error) = found {
        controller.close();
        return Err(error);
    }
    Ok(controller)
}

/// Go `LoadDataController.GetLoadDataReaderInfos`: one opener for each file.
fn get_load_data_reader_infos(controller: &tidb_executor_importer::LoadDataController) -> Vec<LoadDataReaderOpener<'_>> {
    let Some(store) = &controller.data_store else { return Vec::new() };
    controller
        .data_files
        .iter()
        .map(|file| -> LoadDataReaderOpener<'_> {
            Box::new(move || {
                let reader = tidb_lightning_mydump::open_reader(
                    &tidb_gocontext::Context::background(),
                    file,
                    store,
                    tidb_objstore::compressedio::DecompressConfig::default(),
                )
                .map_err(|error| {
                    DriverError::from(tidb_exeerrors::ERR_LOAD_DATA_CANT_READ.gen_with_stack_by_args(&[
                        error.into(),
                        "Please check the INFILE path is correct".into(),
                    ]))
                })?;
                Ok(Box::new(reader) as Box<dyn tidb_lightning_mydump::ReadSeek>)
            })
        })
        .collect()
}

/// Go `createColAssignExprs`: the SET expressions, built once against no
/// schema, and what building them warns, which is kept for `setResult`.
fn create_col_assign_exprs(
    prepared: &PreparedLoadData,
    ctx: &crate::StmtContext,
) -> Result<(Vec<tidb_expr::expression::Expression>, Vec<tidb_context::SqlWarn>), DriverError> {
    let warnings_before = ctx.warning_count();
    let resolver = crate::driver::TableResolver {
        database: None,
        table_name: "",
        columns: &[],
        constant_context: ctx.clone(),
        zone: ctx.session_zone(),
        no_unsigned_subtraction: ctx.no_unsigned_subtraction(),
        div_precision_increment: ctx.div_precision_increment(),
        clause_message: "expression",
        subquery_constants: &[],
    };
    let mut assignment_exprs = Vec::with_capacity(prepared.assignments.len());
    for assignment in &prepared.assignments {
        let expr = tidb_expr::column_resolver::rewrite_expr_resolved(&assignment.value, &resolver)
            .map_err(|error| match error {
                tidb_exprctx::EvalError::UnknownColumn(column) => DriverError::from(
                    tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                        tidb_hack::go_to_lower(&column.go_to_lower()).into(),
                        ("expression".to_owned()).into(),
                    ]),
                ),
                other => DriverError::Exec(crate::ExecError::Eval(other)),
            })?;
        assignment_exprs.push(expr);
    }
    ctx.drain_fold_warnings();
    Ok((assignment_exprs, ctx.split_off_warnings(warnings_before)))
}

/// Go `LoadDataController.GetParser` and `HandleSkipNRows`.
fn get_parser(prepared: &PreparedLoadData, source: Box<dyn tidb_lightning_mydump::ReadSeek>) -> Result<CsvParser, DriverError> {
    let convertor = match &prepared.charset {
        Some(charset) => Some(CharsetConvertor::new(charset, "\u{FFFD}").map_err(wrong_format_config)?),
        None => None,
    };
    let mut parser = CsvParser::from_reader(&prepared.csv, source, convertor)
        .map_err(|error| wrong_format_config(error.to_string()))?;
    for _ in 0..prepared.ignore_lines {
        match parser.read_until_terminator() {
            Ok(_) => {}
            Err(CsvError::Eof) => break,
            Err(error) => return Err(plain_error(error.to_string())),
        }
    }
    Ok(parser)
}

/// Go `LoadDataWorker.setResult`: the assignment expressions' build warnings
/// count once for each row processed.
fn set_result(
    totals: &crate::driver::LoadDataCounts,
    col_assign_expr_warnings: &[tidb_context::SqlWarn],
    ctx: &crate::StmtContext,
) {
    let warnings = (ctx.warning_count() as u64)
        .saturating_add(totals.records.saturating_mul(col_assign_expr_warnings.len() as u64))
        .min(u64::from(u16::MAX));
    if !col_assign_expr_warnings.is_empty() {
        let room = (warnings as usize).saturating_sub(ctx.warning_count());
        ctx.extend_warnings(col_assign_expr_warnings.iter().cycle().take(room).cloned().collect());
    }
    ctx.set_message(format!(
        "Records: {}  Deleted: {}  Skipped: {}  Warnings: {}",
        totals.records,
        totals.deleted,
        totals.records.saturating_sub(totals.copied),
        warnings
    ));
}

/// Go `LoadDataExec.Open` and `Next`: decodes each file, encodes every
/// row and writes it through the INSERT executor, then sets Go's
/// `Records: ...  Deleted: ...  Skipped: ...  Warnings: ...` message.
/// Answers the affected rows and the first allocated id.
pub fn run_load_data(
    prepared: &PreparedLoadData,
    source: LoadDataSource<'_>,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    env: &LoadDataEnv,
) -> Result<(u64, Option<u64>), DriverError> {
    let _ = current_db;
    let readers = match source {
        LoadDataSource::Client(builder) => {
            // Go `LoadDataExec.Open`.
            let file = builder
                .build(&prepared.path)
                .map_err(|error| plain_error(error.to_string()))?;
            vec![Box::new(move || decompress_reader(&prepared.path, file)) as LoadDataReaderOpener<'_>]
        }
        LoadDataSource::Remote(controller) => get_load_data_reader_infos(controller),
    };
    // Go `createInsertValues`.
    if prepared
        .insert_columns
        .iter()
        .any(|column| column.go_lower_eq("_tidb_rowid"))
        && !env.allow_write_row_id
    {
        return Err(plain_error(
            "load data statement for _tidb_rowid are not supported",
        ));
    }
    let TableEntry::Kv(table) = catalog
        .table_in(&prepared.database, &prepared.table)
        .ok_or_else(|| {
            DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.gen_with_stack_by_args(
                    &[(&prepared.database).into(), (&prepared.table).into()],
                ),
            )
        })?
    else {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                .gen_with_stack_by_args(&[prepared.table.clone().into(), "LOAD".into()]),
        ));
    };
    let columns = table.columns().to_vec();

    let (assignment_exprs, col_assign_expr_warnings) = create_col_assign_exprs(prepared, ctx)?;

    let eval_chunk = {
        let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
        chunk.set_num_virtual_rows(1);
        chunk
    };
    let user_vars = ctx.user_vars().cloned();
    // Go `InsertValues.getColDefaultValue` over the table's columns: a
    // non-expression default is computed once and reused for later rows.
    let default_meta: Vec<crate::driver::ColumnDefaultMeta> =
        columns.iter().map(crate::driver::kv_column_metadata).collect();
    let mut default_cache: Vec<Option<Datum>> = vec![None; columns.len()];
    let field_count = prepared.field_mappings.len();
    let restrictive = prepared.restrictive;
    let mut row_count: usize = 0;
    let insert = tidb_ast::InsertStmt {
        hints: Default::default(),
        priority: tidb_ast::StatementPriority::None,
        ignore: prepared.on_duplicate == LoadDataOnDuplicate::Ignore,
        table: tidb_ast::name_path([prepared.database.as_str(), prepared.table.as_str()]),
        partitions: Vec::new(),
        columns: prepared
            .insert_columns
            .iter()
            .map(|column| tidb_ast::name_path([column]))
            .collect(),
        columns_specified: true,
        set_columns: Vec::new(),
        rows: Vec::new(),
        source: None,
        on_duplicate: Vec::new(),
        row_alias: None,
        column_aliases: Vec::new(),
        returning: Default::default(),
        set_syntax: false,
        replace: prepared.on_duplicate == LoadDataOnDuplicate::Replace,
    };
    let mut totals = crate::driver::LoadDataCounts::default();
    let mut first_allocated = None;
    let logger = ctx.logger();
    let mut task_cnt = 0;
    // Go `processOneStream` / `commitWork`: batches of `maxRowsInBatch`.
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/executor/BeforeCommitWork", |_| {});
    for open in readers {
        let mut parser = get_parser(prepared, open()?)?;

        let mut at_eof = false;
        // Go `encodeWorker.parserData2TableData` for the next file row.
        let mut encode_next = |row_count: &mut usize| -> Result<Option<Vec<Datum>>, DriverError> {
            let parsed = match parser.read_row() {
                Ok(parsed) => parsed,
                Err(CsvError::Eof) => return Ok(None),
                Err(error) => return Err(read_failure(&error)),
            };
            *row_count += 1;
            let row_number = *row_count;
            let mismatch = if parsed.len() < field_count {
                Some((
                    &tidb_exeerrors::ERR_WARN_TOO_FEW_RECORDS,
                    format!("Row {row_number} doesn't contain data for all columns"),
                ))
            } else if parsed.len() > field_count {
                Some((
                    &tidb_exeerrors::ERR_WARN_TOO_MANY_RECORDS,
                    format!(
                        "Row {row_number} was truncated; it contained more data than there were input columns"
                    ),
                ))
            } else {
                None
            };
            if let Some((proto, message)) = mismatch {
                if restrictive {
                    return Err(DriverError::from((proto).gen_with_stack(message)));
                }
                ctx.append_warning_parts(proto.to_sql_error().code, &message);
            }
            let set_var = |name: &str, value: Option<&Datum>| {
                if let Some(vars) = &user_vars {
                    let name = name.to_lowercase();
                    match value {
                        Some(value) if !value.is_null() => vars.set_user_var_val(&name, value.clone()),
                        _ => vars.unset_user_var(&name),
                    }
                }
            };
            let mut row = Vec::with_capacity(field_count + assignment_exprs.len());
            for (index, mapping) in prepared.field_mappings.iter().enumerate() {
                let value = parsed.get(index);
                match mapping {
                    FieldMapping::UserVar(name) => set_var(name, value),
                    FieldMapping::Column { offset } => {
                        let column = &columns[*offset];
                        match value {
                            // Missing fields use schema defaults; explicit NULL
                            // and empty fields do not.
                            None if column.generated.is_some() => row.push(Datum::Null),
                            None => {
                                let value = match &default_cache[*offset] {
                                    Some(value) => value.clone(),
                                    None => {
                                        let value = crate::driver::materialize_column_default(
                                            &default_meta[*offset],
                                            crate::driver::DefaultUse::Insert,
                                            ctx,
                                            eval_chunk.get_row(0),
                                        )?;
                                        let is_expr = matches!(
                                            &default_meta[*offset].default_value,
                                            Some(tidb_table::column_default::ColumnDefault::Computed(computed))
                                                if computed.is_expr()
                                        );
                                        if !is_expr {
                                            default_cache[*offset] = Some(value.clone());
                                        }
                                        value
                                    }
                                };
                                row.push(value);
                            }
                            // A generated column's value is never the file's.
                            Some(_) if column.generated.is_some() => row.push(Datum::Null),
                            Some(value) => row.push(value.clone()),
                        }
                    }
                }
            }
            for expr in &assignment_exprs {
                match expr.eval(ctx, eval_chunk.get_row(0)) {
                    Ok(value) => row.push(value),
                    Err(error) => {
                        let error = DriverError::Exec(crate::ExecError::Eval(error));
                        if restrictive {
                            return Err(error);
                        }
                        let rendered = error.to_mysql_error();
                        ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                rendered.code,
                rendered.message.clone(),
                rendered.identity,
            ));
                        row.push(Datum::Null);
                    }
                }
            }
            // `getRow` reads only the insert columns.
            row.truncate(prepared.insert_columns.len());
            Ok(Some(row))
        };
        while !at_eof {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/CommitWorkError").is_some() {
                return Err(plain_error("mock commit work error"));
            }
            let first_row = row_count;
            let mut in_batch = 0;
            let mut row_failed = false;
            let start = std::time::Instant::now();
            let mut next_row = || -> Result<Option<Vec<Datum>>, DriverError> {
                if in_batch == MAX_ROWS_IN_BATCH {
                    return Ok(None);
                }
                match encode_next(&mut row_count).inspect_err(|_| row_failed = true)? {
                    Some(row) => {
                        in_batch += 1;
                        if in_batch == MAX_ROWS_IN_BATCH {
                            logger.info(
                                "batch limit hit when inserting rows",
                                &[
                                    Field::new("maxBatchRows", Value::I64(ctx.executor_chunk_sizes().1 as i64)),
                                    Field::new("totalRows", Value::U64(first_row as u64 + in_batch as u64)),
                                ],
                            );
                        }
                        Ok(Some(row))
                    }
                    None => {
                        at_eof = true;
                        Ok(None)
                    }
                }
            };
            let (counts, allocated) = crate::driver::check_and_insert_one_batch(
                &insert,
                crate::driver::LoadDataRows {
                    next_row: &mut next_row,
                    restrictive,
                    first_row,
                },
                catalog,
                &prepared.database,
                ctx,
            )
            .inspect_err(|error| {
                // A row that cannot be read fails Go's encode worker instead.
                if !row_failed {
                    logger.error("commit error CheckAndInsert", &[tidb_logutil::zap_error(error.error_string())]);
                }
            })?;
            // Go `commitOneTask`, after `checkAndInsertOneBatch`.
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/commitOneTaskErr").is_some() {
                return Err(plain_error("mock commit one task error"));
            }
            totals.records += counts.records;
            totals.deleted += counts.deleted;
            totals.copied += counts.copied;
            first_allocated = first_allocated.or(allocated);
            if counts.records == 0 {
                break;
            }
            task_cnt += 1;
            logger.info(
                "commit one task success",
                &[
                    Field::duration("commit time usage", start.elapsed()),
                    Field::new("keys processed", Value::U64(in_batch as u64)),
                    Field::new("taskCnt processed", Value::U64(task_cnt)),
                ],
            );
        }
    }

    set_result(&totals, &col_assign_expr_warnings, ctx);
    let _ = prepared.local;
    // Go: the statement's `AffectedRows`, every batch's writes.
    Ok((ctx.affected_rows(), first_allocated))
}

/// Go `buildLoadData`'s privilege check and `LoadDataExec`'s preparation,
/// over the session.
pub trait LoadDataExec: crate::show::exec::ShowExec {
    /// Go `LoadDataController`'s session values.
    fn load_data_env(&self) -> LoadDataEnv {
        LoadDataEnv {
            charset_database: self
                .session_vars()
                .get_system("character_set_database")
                .unwrap_or_else(|_| "utf8mb4".to_owned()),
            strict_sql_mode: self.session_vars().sql_mode().has_strict_mode(),
            allow_write_row_id: self
                .session_vars()
                .get_system(tidb_vardef::tidb_vars::TIDB_OPT_WRITE_ROW_ID)
                .is_ok_and(|value| tidb_vardef::option_values::tidb_opt_on(&value)),
            mview_session_vars: tidb_planner::util::MViewSessionVars {
                in_mview_maintenance: self.session_vars().in_mview_maintenance,
                in_restricted_sql: self.session_vars().restricted_sql,
                auth_user: self.privilege_context().map(|(_, user, host)| (user.to_owned(), host.to_owned())),
            },
        }
    }

    /// Go `buildLoadData`'s visit info: INSERT on the table, and DELETE too
    /// for REPLACE, named by the table as written.
    fn load_data_privileges(
        &self,
        schema: &str,
        table: &str,
        on_duplicate: LoadDataOnDuplicate,
    ) -> Result<(), DriverError> {
        let Some((_, user, host)) = self.privilege_context() else {
            return Ok(());
        };
        let mut required = vec![tidb_mysql::InsertPriv];
        if on_duplicate == LoadDataOnDuplicate::Replace {
            required.push(tidb_mysql::DeletePriv);
        }
        for privilege in required {
            let granted =
                tidb_privilege::verification::mem_db_verdict_mask(schema, privilege.bit())
                    .unwrap_or_else(|| self.has_scoped_privilege(schema, table, privilege));
            if !granted {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(
                        &[
                            privilege.print_name().into(),
                            user.to_owned().into(),
                            host.to_owned().into(),
                            table.to_owned().into(),
                        ],
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Everything Go checks before `LoadDataExec.Open`: the table, the
    /// privileges, then the executor builder and `NewLoadDataWorker`.
    fn prepare_load_data(&mut self, load: &LoadDataStmt) -> Result<PreparedLoadData, DriverError>;
}
