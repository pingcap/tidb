// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/ddl`'s `CREATE TABLE` **metadata** builder: one parsed
//! `CREATE TABLE` in, the `TableInfo` a real TiDB would persist out.
//!
//! This is the metadata half of `BuildTableInfoFromAST` only — everything that
//! decides what bytes land under `DB:<id>` / `Table:<id>`. It is deliberately
//! NOT the DDL job framework, and it writes no index data: for a brand-new
//! empty table there is none to write.
//!
//! The Go path this transcreates, in order:
//!
//! * `BuildTableInfoWithStmt` — resolve the table charset/collation, then
//!   `buildColumnsAndConstraints`, then `BuildTableInfo`.
//! * `buildColumnAndConstraint` — resolve each column's charset/collation
//!   (`getCharsetAndCollateInColumnDef` -> `ResolveCharsetCollation` ->
//!   `OverwriteCollationWithBinaryFlag`), then `setCharsetCollationFlenDecimal`
//!   fills in the declared type's default flen/decimal.
//! * `columnDefToCol` — walk the column options in written order, then
//!   `processDefaultValue` (`setTimestampDefaultValue`, `setYearDefaultValue`,
//!   `setNoDefaultValueFlag`) and `processColumnFlags`.
//! * `setColumnFlagWithConstraint` — a table-level constraint stamps
//!   `PriKeyFlag`/`UniqueKeyFlag`/`MultipleKeyFlag` on its first column.
//! * `BuildTableInfo` — allocate column IDs, decide the handle
//!   (`ShouldBuildClusteredIndex`), then build one `IndexInfo` per surviving
//!   constraint with `AllocateIndexID`.
//!
//! **The declared type -> `FieldType` rule set is NOT owned here.** It lives in
//! [`crate::column_field_type`] and is SHARED with the
//! runnable-path `CREATE TABLE` builder (the in-process appliers), because the two
//! had drifted apart on five rules at once and four of this campaign's
//! accept-then-discard bugs were the two disagreeing about the same statement.
//! What stays here is this tier's own end: the charset/collation resolution
//! over Go's string-named registry, the column OPTIONS walk, and the
//! constraint/index lowering onto a `TableInfo`.
//!
//! **Ground truth.** Every rule here is checked field-for-field against the
//! `TableInfo`s a real TiDB v8.5 builds for its own `mysql.*` bootstrap DDL,
//! captured by running Go's own `ddl.BuildTableInfoFromAST` over
//! `pkg/session`'s `systemTablesOfBaseNextGenVersion` under the exact context
//! classic bootstrap uses (`mysql.ModeNone`, `ClusteredIndexDefModeIntOnly`).
//! The capture is `tests/data/mysql_bootstrap_tableinfos.json` and the
//! comparison is `tests/mysql_bootstrap_tableinfo_source.rs`.
//! That capture defines the metadata target; it does not authorize a live
//! session path to reuse `ModeNone`. [`build_table_info`] is the explicit
//! bootstrap/fixture entrypoint, while live callers pass their statement
//! context through [`build_table_info_from_ast`].
//!
//! **What is refused rather than guessed.** Validity checks Go performs on top
//! of the metadata (index length limits, too-long identifiers, generated-column
//! dependency resolution, foreign keys, partitioning, `AUTO_INCREMENT`'s
//! allocator wiring) are not reproduced; a declaration needing one is refused
//! by name in [`build_table_info`], before any caller spends a timestamp.

use std::borrow::Cow;
use std::fmt;

use tidb_terror::MysqlError;

use tidb_ast::IndexType;
use tidb_ast::{CiString, IndexOption, IndexOptions};
use crate::create_table::{Constraint, ConstraintType};
use tidb_ast::{
    ColumnDef, ColumnOption, ColumnType, CreateTableStmt, Expr, IndexPart,
    InlineKeyKind, 
};
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
// The declared-type -> `FieldType` rule set is SHARED with the runnable-path
// `CREATE TABLE` builder; see `column_field_type`'s module doc for why.
use crate::column_field_type::{
    build_field_type as build_shared_field_type,
    process_column_flags, check_too_big_field_length_and_try_auto_convert, ColumnTypeError,
};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_hack::GoCaseCompare;
use tidb_model::column::{
    ColumnDefaultValue, ColumnInfo, GoAny, GoStringSet, CURR_LATEST_COLUMN_INFO_VERSION,
};
use tidb_model::index::ColumnarIndexType;
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_model::GoShared;

/// Go `types.UnspecifiedLength`.
pub const UNSPECIFIED_LENGTH: i64 = -1;

use tidb_context::WarnErr;
use tidb_vardef::modes::ClusteredIndexDefMode;
use tidb_expr::EvalErrorSql;

/// Go `errCheckConstraintIsOff` (`pkg/ddl/executor.go`): a plain
/// `errors.NewNoStackError`, so it carries no error class and reaches
/// `SHOW WARNINGS` as 1105.
pub(crate) fn err_check_constraint_is_off() -> WarnErr {
    WarnErr::Message(format!(
        "{} is off",
        tidb_vardef::tidb_vars::TIDB_ENABLE_CHECK_CONSTRAINT
    ))
}

/// Why a statement cannot be built as written.
///
/// Every value is produced before any caller reads a snapshot or spends a PD
/// timestamp, so a refusal never leaves a partial change behind.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DdlAdmissionError {
    /// Exact, self-contained explanation naming the offending clause.
    pub reason: String,
    /// The MySQL error number the client is told.
    pub code: u16,
    /// The Go `*terror.Error` identity (class and code) the refusal is raised
    /// as, `None` for a plain `errors.Errorf` (1105) with no Go counterpart.
    /// Go's `Error()` prints it as `[class:code]`, and the persisted job
    /// error carries it.
    pub identity: Option<tidb_terror::TerrorIdentity>,
}

impl DdlAdmissionError {
    /// Go `dbterror.ErrUnsupportedDDLOperation` (8200, `Unsupported %s`): a
    /// table shape this node will not create because it could not then serve
    /// it. Refusing under Go's own errno is what lets a client tell "this
    /// server does not do that" from an internal failure.
    pub fn unsupported(what: impl Into<String>) -> Self {
        Self::from_terror(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&[what.into().into()]),
        )
    }

    /// The refusal for a Go error raised as Go raises it
    /// (`ErrX.GenWithStackByArgs(...)`).
    #[must_use]
    pub fn from_terror(error: &tidb_terror::TerrorError) -> Self {
        Self {
            reason: error.message().to_owned(),
            code: error.to_sql_error().code,
            identity: Some(error.identity()),
        }
    }

    /// A refusal Go raises as a plain `errors.Errorf` (1105, no class).
    pub fn plain(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            code: GENERIC_ERROR_CODE,
            identity: None,
        }
    }

    /// A refusal carrying an already classified driver-tier failure.
    #[must_use]
    pub fn from_mysql_error(error: MysqlError) -> Self {
        Self {
            reason: error.message,
            code: error.code,
            identity: error.identity,
        }
    }

    /// The refusal as the client's MySQL error, the inverse of
    /// [`Self::from_mysql_error`].
    #[must_use]
    pub fn to_mysql_error(&self) -> MysqlError {
        MysqlError::new(self.code, self.sql_state(), self.reason.clone())
            .with_identity(self.identity)
    }

    /// The SQLSTATE paired with [`Self::code`] by Go's MySQL error catalog.
    ///
    /// Keeping this derivation on the admission error prevents transport
    /// callers from preserving the errno while silently flattening every DDL
    /// refusal back to `HY000`.
    #[must_use]
    pub fn sql_state(&self) -> [u8; 5] {
        tidb_mysql::errors::mysql_state(self.code)
            .as_bytes()
            .try_into()
            .expect("the MySQL error catalog stores five-byte SQLSTATEs")
    }
}

/// The MySQL error number for a refusal that has no Go code of its own.
pub const GENERIC_ERROR_CODE: u16 = 1105;
/// Go `mysql.MaxConstraintIdentifierLen`.
impl fmt::Display for DdlAdmissionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.reason)
    }
}

impl std::error::Error for DdlAdmissionError {}

/// A DDL admission result.
pub type Refusal<T> = Result<T, DdlAdmissionError>;

/// Go `BuildTableInfoFromAST` -> `buildTableInfoWithCheck` under `context`:
/// [`crate::create_table::build_table_info_with_stmt`] (`BuildTableInfoWithStmt`), then
/// [`check_table_info_valid_with_stmt`] and [`check_table_info_valid_extra`]
/// -- the statement-free build bootstrap uses for its system tables.
///
/// `enable_check_constraint` is Go's `vardef.EnableCheckConstraint.Load()`
/// as the caller's node holds it (see [`crate::create_table::build_table_info_with_stmt`]).
pub fn build_table_info_from_ast(
    create: &CreateTableStmt,
    db_charset: &str,
    db_collate: &str,
    context: &tidb_metabuild::Context,
    enable_check_constraint: bool,
) -> Refusal<TableInfo> {
    let schema = match create.name.as_slice() {
        [schema, _] => schema.to_string(),
        _ => String::new(),
    };
    let mut tb_info = crate::create_table::build_table_info_with_stmt(
        context,
        create,
        None,
        &schema,
        db_charset,
        db_collate,
        None,
        enable_check_constraint,
    )?;
    // checkTableInfoValidWithStmt will do the constant fold the partition
    // expression first, then checkTableInfoValidExtra will pass the
    // tableInfo check successfully.
    check_table_info_valid_with_stmt(context, &tb_info, &schema, &create.columns, false)?;
    check_table_info_valid_extra(
        &mut |warning| context.append_warning(warning),
        None,
        &schema,
        &mut tb_info,
    )?;
    Ok(tb_info)
}

/// Go `BuildTableInfoWithLike` (`create_table.go`): `refer`'s public
/// definition named `schema`.`table`, with the statement's temporary kind
/// (`setTemporaryType`) and Go's reset list -- the auto-increment counter,
/// the foreign keys, the cache status and the TiFlash replica's
/// availability -- and the CHECK constraints renamed for the new table.
pub fn build_table_info_with_like(
    schema: &str,
    table: &str,
    refer: &TableInfo,
    temporary: tidb_ast::CreateTableTemporary,
    on_commit_delete: bool,
) -> Refusal<TableInfo> {
    // Go names the TARGET schema with the source's name here
    // (`ErrWrongObject.GenWithStackByArgs(ident.Schema, referTblInfo.Name,
    // "BASE TABLE")`).
    if refer.is_sequence() || refer.is_view() {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack(format!(
                "'{schema}.{}' is not BASE TABLE",
                refer.name.original()
            )),
        ));
    }
    let temp_table_type = crate::set_temporary_type(temporary, on_commit_delete)
        .map_err(DdlAdmissionError::from_mysql_error)?;
    let mut info = refer.clone_like_go();
    info.temp_table_type = temp_table_type;
    // Go `referTblInfo.Cols()` and the PUBLIC indices: a column or index
    // still being added is not part of the definition being copied.
    info.columns = tidb_model::GoSharedPointerSlice::from_handles(
        info.columns
            .iter_deref()
            .filter(|column| column.read().state == SchemaState::PUBLIC)
            .map(Some)
            .collect(),
    );
    info.indices = tidb_model::GoSharedPointerSlice::from_handles(
        info.indices
            .iter_deref()
            .filter(|index| index.read().state == SchemaState::PUBLIC)
            .map(Some)
            .collect(),
    );
    info.constraints = tidb_model::GoSharedPointerSlice::from_handles(
        info.constraints
            .iter_deref()
            .filter(|constraint| constraint.read().state == SchemaState::PUBLIC)
            .map(Some)
            .collect(),
    );
    info.name = CiString::from(table);
    info.auto_inc_id = 0;
    info.foreign_keys = tidb_model::GoSharedPointerSlice::from_handles(Vec::new());
    info.lock = None;
    info.exchange_partition_info = None;
    // Go master: a copy is a plain table -- no materialized view, log,
    // shadow or base-table metadata comes with it.
    info.materialized_view_base = None;
    info.materialized_view = None;
    info.materialized_view_shadow = None;
    info.materialized_view_log = None;
    info.table_cache_status_type = tidb_model::TableCacheStatusType::DISABLE;
    // Go master 53dfbb9d6d: a copy of an importing or restoring table is a
    // normal table.
    info.mode = tidb_model::TableMode::NORMAL;
    if temporary == tidb_ast::CreateTableTemporary::None {
        if let Some(replica) = &info.tiflash_replica {
            // Go copies the replica before clearing availability, so the
            // source's metadata stays as it is.
            let mut replica = replica.read().clone();
            replica.available = false;
            replica.available_partition_ids = Default::default();
            info.tiflash_replica = Some(GoShared::new(replica));
        }
    } else {
        // A temporary table has no TiFlash replica, TTL or affinity.
        info.tiflash_replica = None;
        info.ttl_info = None;
        info.affinity = None;
    }
    if let Some(partition) = &info.partition {
        let mut partition = partition.write();
        partition.definitions = clone_partition_definitions(&partition.definitions);
        // What a running DDL job keeps of the source's partitions is not the
        // new table's.
        partition.clear_reorg_intermediate_info();
        partition.adding_definitions = Default::default();
        partition.dropping_definitions = Default::default();
        partition.new_partition_ids = Default::default();
        partition.original_partition_ids_order = Default::default();
        partition.ddl_update_indexes = Default::default();
        partition.states = Default::default();
    }
    // Go `renameCheckConstraint`: target-local names from `<table>_chk_1` in
    // declaration order, pointed at the target table.
    for (offset, constraint) in info.constraints.iter_deref().enumerate() {
        let mut constraint = constraint.write();
        constraint.name =
            CiString::new(format!("{}_chk_{}", tidb_hack::go_to_lower(table), offset + 1));
        constraint.table = CiString::from(table);
    }
    Ok(info)
}

/// Go `clonePartitionDefinitions`: the definitions with their own LIST values.
fn clone_partition_definitions(
    definitions: &GoSharedSlice<tidb_model::PartitionDefinition>,
) -> GoSharedSlice<tidb_model::PartitionDefinition> {
    GoSharedSlice::from_vec(definitions.map_visible(|definition| {
        let mut cloned = definition.clone_like_go();
        if definition.in_values.is_allocated() {
            cloned.in_values = GoSharedSlice::from_vec(
                definition
                    .in_values
                    .map_visible(|values| GoSharedSlice::from_vec(values.snapshot())),
            );
        }
        cloned
    }))
}

/// Go `CreateTable`'s region split loop (`executor.go:1053`), after
/// `checkTableInfoValidWithStmt`: each `SPLIT ...` clause normalized
/// (`normalizeSplitPolicy`) and recorded where it says -- the table's own
/// keyspace or the named index.
pub fn set_create_table_split_policies(
    create: &CreateTableStmt,
    tb_info: &mut TableInfo,
    location: &tidb_datatype::SessionTimeZone,
) -> Refusal<()> {
    for split in &create.splits {
        let target = match &split.target {
            tidb_ast::SplitTarget::Table => crate::split_region::SplitPolicyTarget::Table,
            tidb_ast::SplitTarget::PrimaryKey => {
                crate::split_region::SplitPolicyTarget::PrimaryKey
            }
            tidb_ast::SplitTarget::Index(name) => {
                crate::split_region::SplitPolicyTarget::Index(name)
            }
        };
        let (index_name, policy) =
            crate::split_region::normalize_split_policy(target, &split.option, tb_info, location)
                .map_err(default_admission_error)?;
        set_region_split_policy(tb_info, &index_name, policy);
    }
    Ok(())
}

/// Go `checkTableInfoValidWithStmt` (`create_table.go:511`), run on the
/// built `TableInfo` of a CREATE TABLE -- written out or copied by `LIKE`.
///
/// The parsed column definitions retain the qualifiers and functions used in
/// generated expressions. A CREATE TABLE LIKE statement has no definitions.
/// Partition checks run while building the partition metadata.
///
/// # Errors
///
/// A generated expression is invalid, a required primary key is absent, or
/// the TTL definition is invalid. `referred_by_foreign_key` is what Go's
/// `checkTTLInfoValid` reads off `ctx.GetInfoSchema()`: whether another
/// table's foreign key names this one.
pub fn check_table_info_valid_with_stmt(
    ctx: &tidb_metabuild::Context,
    tb_info: &TableInfo,
    schema: &str,
    definitions: &[ColumnDef],
    referred_by_foreign_key: bool,
) -> Refusal<()> {
    check_generated_columns(definitions, schema, tb_info, ctx)?;
    // Check if table has a primary key if required.
    if ctx.primary_key_required() && tb_info.get_pk_name().original().is_empty() {
        return Err(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_TABLE_WITHOUT_PRIMARY_KEY
                .gen_with_stack_by_args(&[]),
        ));
    }
    if tb_info.ttl_info.is_some() {
        check_ttl_info_valid(tb_info, referred_by_foreign_key).map_err(default_admission_error)?;
    }
    Ok(())
}

/// Go `checkTableInfoValidExtra` (`create_table.go:649`): a table about to be
/// created, from an untrusted source, checked for name length, duplicate and
/// too-long columns, column and index counts, column attributes, global
/// indexes, its charset and collation, and then `checkTableInfoValid`.
/// `append_warning` is Go's `ec errctx.Context`.
///
/// `tiflash_stores` is what Go's `checkColumnarIndexIfNeedTiFlashReplica`
/// reads off `store`.
///
/// # Errors
///
/// The first of Go's errors the table trips.
pub fn check_table_info_valid_extra(
    append_warning: &mut dyn FnMut(WarnErr),
    tiflash_stores: Option<&dyn Fn() -> Result<u64, String>>,
    db_name: &str,
    tb_info: &mut TableInfo,
) -> Refusal<()> {
    crate::check_too_long_identifier(tb_info.name.original()).map_err(default_admission_error)?;
    let columns = tb_info.columns.iter_deref().collect::<Vec<_>>();
    check_duplicate_column(&columns)?;
    for column in &columns {
        crate::check_too_long_identifier(column.read().name.original())
            .map_err(default_admission_error)?;
    }
    check_too_many_columns(columns.len())?;
    check_too_many_indexes(tb_info.indices.len()).map_err(default_admission_error)?;
    for column in &columns {
        let column = column.read();
        check_column_attributes(column.name.original(), &column.field_type)?;
    }
    check_global_indexes(append_warning, tb_info)?;
    check_columnar_index_if_need_tiflash_replica(tiflash_stores, db_name, tb_info)?;
    check_charset_and_collation(&tb_info.charset, &tb_info.collate)?;
    let old_state = std::mem::replace(&mut tb_info.state, tidb_model::SchemaState::PUBLIC);
    let checked = check_table_info_valid(tb_info);
    tb_info.state = old_state;
    checked
}

/// Go `checkDuplicateColumn`: `ErrColumnExists` (1060) naming the second
/// column whose lowercase name was already seen.
fn check_duplicate_column(cols: &[GoShared<ColumnInfo>]) -> Refusal<()> {
    let mut col_names = std::collections::HashSet::with_capacity(cols.len());
    for col in cols {
        let col = col.read();
        if !col_names.insert(col.name.lowercase().to_owned()) {
            return Err(DdlAdmissionError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
                    .gen_with_stack_by_args(&[col.name.original().into()]),
            ));
        }
    }
    Ok(())
}

/// Go `checkTooManyColumns`: `ErrTooManyFields` (1117) above
/// `config.TableColumnCountLimit`.
pub(crate) fn check_too_many_columns(column_count: usize) -> Refusal<()> {
    let limit = tidb_config::config_tree::config::get_global_config().table_column_count_limit;
    if u64::try_from(column_count).unwrap_or(u64::MAX) > u64::from(limit) {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_TOO_MANY_FIELDS.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// Go `checkTooManyIndexes`: `ErrTooManyKeys` (1069) above the configured
/// `index-limit`.
///
/// # Errors
///
/// 1069 naming the limit.
pub fn check_too_many_indexes(index_count: usize) -> Result<(), MysqlError> {
    let limit = tidb_config::config_tree::config::get_global_config().index_limit;
    if i64::try_from(index_count).unwrap_or(i64::MAX) > limit {
        return Err(MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_MANY_KEYS.gen_with_stack_by_args(&[limit.into()]),
        ));
    }
    Ok(())
}

/// Go `checkGlobalIndexes` -> `checkGlobalIndex`: a GLOBAL index needs a
/// partitioned table, and one with a prefix or VIRTUAL generated part warns
/// that auto analyze cannot sample it
/// (`validateGlobalIndexWithGeneratedColumns`).
fn check_global_indexes(
    append_warning: &mut dyn FnMut(WarnErr),
    tb_info: &TableInfo,
) -> Refusal<()> {
    let is_partitioned = tb_info
        .get_partition_info()
        .is_some_and(|partition| partition.read().partition_type != tidb_ast::PartitionType::NONE);
    for index_info in tb_info.indices.iter_deref() {
        let index_info = index_info.read();
        if !index_info.global {
            continue;
        }
        if !is_partitioned {
            return Err(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                    .gen_with_stack_by_args(&["Global Index on non-partitioned table".into()]),
            ));
        }
        validate_global_index_with_generated_columns(
            append_warning,
            tb_info,
            index_info.name.original(),
            &index_info.columns,
        );
    }
    Ok(())
}

/// Go `validateGlobalIndexWithGeneratedColumns`: auto analyze is not
/// effective when a global index contains prefix columns or virtual generated
/// columns, so Go warns once.
pub(crate) fn validate_global_index_with_generated_columns(
    append_warning: &mut dyn FnMut(WarnErr),
    tb_info: &TableInfo,
    index_name: &str,
    index_columns: &tidb_model::GoSharedPointerSlice<tidb_model::IndexColumn>,
) {
    for col in index_columns.iter_deref() {
        let col = col.read();
        let is_virtual_generated = usize::try_from(col.offset)
            .ok()
            .and_then(|offset| tb_info.columns.get(offset))
            .is_some_and(|column| column.read().is_virtual_generated());
        let is_prefix_col = col.length != tidb_datatype::UNSPECIFIED_LENGTH;
        if is_virtual_generated || is_prefix_col {
            append_warning(WarnErr::Terror(
                tidb_dbterror::ERR_WARN_GLOBAL_INDEX_NEED_MANUALLY_ANALYZE
                    .fast_gen_by_args(&[index_name.into()]),
            ));
            return;
        }
    }
}

/// Go `checkCharsetAndCollation` (`executor.go:1546`).
pub fn check_charset_and_collation(cs: &str, co: &str) -> Refusal<()> {
    if !tidb_charset::valid_charset_and_collation(cs, co) {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNKNOWN_CHARACTER_SET
                .gen_with_stack_by_args(&[cs.into()]),
        ));
    }
    if !co.is_empty() {
        crate::column_types::get_collation_by_name(co).map_err(default_admission_error)?;
    }
    Ok(())
}

/// Go `checkTableInfoValid`: the table must build from `tbl_info`
/// (`TableFromMeta`, which drops the CHECK constraints of missing columns
/// from it), so that a job never stores a definition no server can load; and
/// `checkInvisibleIndexOnPK`, since a change can turn an invisible unique
/// index into the implicit primary key.
///
/// # Errors
///
/// What building the table raises, or 3522 for an invisible primary key.
pub fn check_table_info_valid(tbl_info: &mut TableInfo) -> Refusal<()> {
    tidb_table::table_from_meta::remove_invalid_check_constraints_info(tbl_info);
    if !tbl_info.is_view() && !tbl_info.is_sequence() {
        tidb_table::table_from_meta::table_from_meta(
            tbl_info,
            &tidb_table::table_from_meta::AutoIdSource::Unavailable,
        )
        .map_err(DdlAdmissionError::from_mysql_error)?;
    }
    check_invisible_index_on_pk(tbl_info)
}

/// Go `checkInvisibleIndexOnPK` (`executor.go`): a table whose primary key
/// is an index (not the row handle) may not make it invisible.
///
/// # Errors
///
/// 3522 for an invisible primary key.
pub fn check_invisible_index_on_pk(tbl_info: &TableInfo) -> Refusal<()> {
    if tbl_info.pk_is_handle {
        return Ok(());
    }
    if tbl_info
        .get_primary_key()
        .is_some_and(|primary| primary.read().invisible)
    {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_PK_INDEX_CANT_BE_INVISIBLE.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// Records a normalized split policy where Go's DDL puts it:
/// `TableInfo.TableSplitPolicy` for the table's keyspace, else the named
/// index's `RegionSplitPolicy`.
pub fn set_region_split_policy(
    table: &mut TableInfo,
    index_name: &str,
    policy: tidb_model::RegionSplitPolicy,
) {
    if index_name.is_empty() {
        table.table_split_policy = Some(GoShared::new(policy));
        return;
    }
    if let Some(index) = table
        .indices
        .iter_deref()
        .find(|index| index.read().name.lowercase() == index_name)
    {
        index.write().region_split_policy = Some(GoShared::new(policy));
    }
}

/// Go `checkTTLInfoValid`, in its order: a temporary table has no TiKV rows to
/// expire (8151); the interval must evaluate (`checkTTLIntervalExpr`); a
/// clustered composite primary key may not hold a FLOAT / DOUBLE column
/// (`checkPrimaryKeyForTTLTable`, 8153); a table another table's foreign key
/// refers to cannot take one (8152); and the column must exist and be DATE,
/// DATETIME or TIMESTAMP (`checkTTLInfoColumnType`, 1054 / 8148).
pub fn check_ttl_info_valid(
    table: &TableInfo,
    referred_by_foreign_key: bool,
) -> Result<(), MysqlError> {
    let Some(ttl) = table.ttl_info.as_ref().map(|ttl| ttl.read().clone()) else {
        return Ok(());
    };
    if table.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TEMP_TABLE_NOT_ALLOWED_WITH_TTL
                .gen_with_stack_by_args(&[]),
        ));
    }
    tidb_ttl::eval_expire_time(
        &chrono::Utc::now(),
        &ttl.interval_expr_str,
        tidb_ttl::TimeUnitType::from_i64(ttl.interval_time_unit),
    )
    .map_err(|error| error.to_mysql_error())?;
    crate::check_ttl_job_interval(&ttl.job_interval)?;
    if table.is_common_handle {
        if let Some(primary) = table
            .indices
            .iter_deref()
            .find(|index| index.read().primary)
        {
            let float_key = primary.read().columns.iter_deref().any(|part| {
                tidb_model::column::find_column_info(&table.columns, part.read().name.original())
                    .is_some_and(|column| {
                        matches!(
                            column.read().field_type.code(),
                            FieldTypeCode::Float | FieldTypeCode::Double
                        )
                    })
            });
            if float_key {
                return Err(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_PRIMARY_KEY_TYPE_WITH_TTL
                        .gen_with_stack_by_args(&[]),
                ));
            }
        }
    }
    if referred_by_foreign_key {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_TTL_REFERENCED_BY_FK
                .gen_with_stack_by_args(&[]),
        ));
    }
    let named = ttl.column_name.original();
    match tidb_model::column::find_column_info(&table.columns, named) {
        None => Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_BAD_FIELD
                .gen_with_stack_by_args(&[named.to_owned().into(), "TTL config".into()]),
        )),
        Some(column) if !column.read().field_type.code().is_type_time() => {
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_COLUMN_IN_TTL_CONFIG
                    .gen_with_stack_by_args(&[named.to_owned().into()]),
            ))
        }
        Some(_) => Ok(()),
    }
}

/// Go `checkGeneratedColumn` and `verifyColumnGeneration`.
fn check_generated_columns(
    definitions: &[ColumnDef],
    schema: &str,
    tb_info: &TableInfo,
    context: &tidb_metabuild::Context,
) -> Refusal<()> {
    let table = tb_info.name.original();
    if !definitions.iter().any(|column| {
        column
            .options
            .iter()
            .any(|option| matches!(option, ColumnOption::Generated { .. }))
    }) {
        return Ok(());
    }
    let mut columns = std::collections::HashMap::with_capacity(definitions.len());
    let mut auto_increment = None;
    for (position, def) in definitions.iter().enumerate() {
        let name = tidb_mysql::to_lowercase_cow(&def.name);
        for option in &def.options {
            match option {
                ColumnOption::Generated { expression, .. } => {
                    crate::expression_index::check_illegal_fn_4_generated(
                        name.as_ref(),
                        crate::expression_index::GenType::Column,
                        expression,
                    )
                    .map_err(default_admission_error)?;
                }
                ColumnOption::AutoIncrement => auto_increment = Some(name.clone()),
                _ => {}
            }
        }
        let (generated, dependencies) =
            crate::generated_column::find_depended_column_names(schema, table, def)
                .map_err(default_admission_error)?;
        columns.insert(name, (position, generated, dependencies));
    }
    // Go checks auto-increment dependencies before checking declaration order.
    if let Some(auto) = auto_increment.filter(|_| !context.enable_auto_increment_in_generated()) {
        for (name, (_, _, dependencies)) in &columns {
            if dependencies
                .iter()
                .any(|dependency| dependency == auto.as_ref())
            {
                return Err(DdlAdmissionError::from_terror(
                    &tidb_dbterror::ERR_GENERATED_COLUMN_REF_AUTO_INC
                        .gen_with_stack_by_args(&[name.as_ref().into()]),
                ));
            }
        }
    }
    for def in definitions {
        // Duplicate names resolve to their last definition, as in Go's map.
        let name = tidb_mysql::to_lowercase_cow(&def.name);
        let (position, _, dependencies) = &columns[name.as_ref()];
        for dependency in dependencies {
            let Some((source, generated, _)) = columns.get(dependency.as_str()) else {
                return Err(generated_column_admission_error(
                    tidb_table::generated_column::GeneratedDdlError::UnknownDependency(
                        dependency.clone(),
                    ),
                ));
            };
            if *generated && source >= position {
                return Err(generated_column_admission_error(
                    tidb_table::generated_column::GeneratedDdlError::NonPrior,
                ));
            }
        }
    }
    let generated_exprs: Vec<&Expr> = definitions
        .iter()
        .flat_map(|def| def.options.iter())
        .filter_map(|option| match option {
            ColumnOption::Generated { expression, .. } => Some(expression),
            _ => None,
        })
        .collect();
    crate::generated_column::check_generated_column_exprs(
        tb_info,
        &generated_exprs,
        &context.get_expr_ctx().get_eval_ctx().time_zone(),
        context.get_expr_ctx().get_eval_ctx().like_default_escape(),
    )
    .map_err(generated_column_admission_error)
}

/// Go `checkCreateIndexGrammar` and `checkConstraintGrammar` past their name
/// checks: a VECTOR or FULLTEXT key is rewritten into a columnar index of
/// that type, then the options and the parts are checked. Returns whether the
/// key is columnar and `Option.Tp` after the rewrite.
///
/// # Errors
/// Go's `ErrUnsupportedIndexType` and `ErrUnsupportedAddColumnarIndex`.
pub fn check_index_grammar(
    kind: tidb_ast::IndexKind,
    options: &IndexOptions,
    parts: &[IndexPart],
) -> Refusal<(bool, IndexType)> {
    let declared = options.index_type.unwrap_or(IndexType::INVALID);
    let refusal = |format: &str| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE.fast_gen(format, &[declared.sql().into()]),
        ))
    };
    let (is_columnar, tp) = match kind {
        tidb_ast::IndexKind::Vector => {
            if declared != IndexType::INVALID && declared != IndexType::HNSW {
                return refusal("'USING %s' is not supported for VECTOR INDEX");
            }
            (true, IndexType::VECTOR)
        }
        tidb_ast::IndexKind::Fulltext => {
            check_full_text_parser_names(parts.iter().flat_map(column_parsers))?;
            if declared != IndexType::INVALID {
                return refusal("'USING %s' is not supported for FULLTEXT INDEX");
            }
            (true, IndexType::FULLTEXT)
        }
        tidb_ast::IndexKind::Columnar => (true, declared),
        tidb_ast::IndexKind::Ordinary
        | tidb_ast::IndexKind::Unique
        | tidb_ast::IndexKind::Spatial => (false, declared),
    };
    check_index_options(is_columnar, tp, options)?;
    check_index_specs(tp, parts)?;
    Ok((is_columnar, tp))
}

/// Go `checkIndexOptions`, `tp` being `indexOptions.Tp` after the rewrite of
/// `checkConstraintGrammar`.
fn check_index_options(is_columnar: bool, tp: IndexType, options: &IndexOptions) -> Refusal<()> {
    let refusal = |format: &str, arg: &str| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE.fast_gen(format, &[arg.into()]),
        ))
    };
    if is_columnar {
        match tp {
            IndexType::VECTOR | IndexType::INVERTED => {}
            IndexType::FULLTEXT => {
                check_full_text_parser_names(options.full_text_parser.as_ref())?;
            }
            IndexType::INVALID => {
                return Err(DdlAdmissionError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE
                        .fast_gen("COLUMNAR INDEX must specify 'USING <index_type>'", &[]),
                ));
            }
            other => return refusal("'USING %s' is not supported for COLUMNAR INDEX", other.sql()),
        }
        if options.visibility == Some(tidb_ast::IndexVisibility::Invisible) {
            return refusal("INVISIBLE can not be used in %s INDEX", tp.sql());
        }
        return Ok(());
    }
    match tp {
        IndexType::HNSW => Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE
                .fast_gen("'USING HNSW' can be only used for VECTOR INDEX", &[]),
        )),
        IndexType::VECTOR | IndexType::INVERTED | IndexType::FULLTEXT => {
            refusal("'USING %s' can be only used for COLUMNAR INDEX", tp.sql())
        }
        _ => Ok(()),
    }
}

/// Go `checkFullTextColumnParserNames`, and the same check of an index's own
/// parser.
fn check_full_text_parser_names<'a>(
    parsers: impl IntoIterator<Item = &'a tidb_ast::FullTextParserSpec>,
) -> Refusal<()> {
    match parsers
        .into_iter()
        .find(|parser| parser.parser_type == tidb_model::index::full_text_parser_type::INVALID)
    {
        None => Ok(()),
        Some(parser) => Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE
                .fast_gen("Unsupported parser '%s'", &[parser.parser_name.original().into()]),
        )),
    }
}

/// The parsers a key part names itself.
fn column_parsers(part: &IndexPart) -> &[tidb_ast::FullTextParserSpec] {
    match part {
        IndexPart::Column { parsers, .. } => parsers,
        IndexPart::Expr { .. } => &[],
    }
}

/// Go `checkIndexSpecs`.
fn check_index_specs(tp: IndexType, parts: &[IndexPart]) -> Refusal<()> {
    let refusal = |message: &str| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen(message, &[]),
        ))
    };
    let one = |column: bool| match parts {
        [IndexPart::Column { .. }] => column,
        [IndexPart::Expr { .. }] => !column,
        _ => false,
    };
    match tp {
        IndexType::VECTOR if !one(false) => refusal(
            "VECTOR INDEX must specify an expression like ((VEC_XX_DISTANCE(<COLUMN>)))",
        ),
        IndexType::INVERTED if !one(true) => {
            refusal("COLUMNAR INDEX of INVERTED type must specify one column name")
        }
        // Go (dcce6845eaa): a FULLTEXT index takes several columns.
        IndexType::FULLTEXT if parts.is_empty() => {
            refusal("FULLTEXT index must specify at least one column name")
        }
        IndexType::FULLTEXT if parts.iter().any(|part| !matches!(part, IndexPart::Column { .. })) => {
            refusal("FULLTEXT index must specify column names")
        }
        _ => Ok(()),
    }
}

/// Go `buildFullTextInfoWithCheck` (dcce6845eaa), `shared_parser` being the
/// index's own `WITH PARSER`.
fn build_full_text_info_with_check(
    parts: &[IndexPart],
    shared_parser: Option<&tidb_ast::FullTextParserSpec>,
    table: &TableInfo,
) -> Refusal<tidb_model::index::FullTextIndexInfo> {
    use tidb_model::index::{full_text_parser_sql_name, full_text_parser_type};
    let refusal = |message: String| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen_by_args(&[message.into()]),
        ))
    };
    let mut columns = Vec::with_capacity(parts.len());
    for part in parts {
        let IndexPart::Column {
            name,
            prefix_len,
            desc,
            parsers,
            ..
        } = part
        else {
            return refusal("fulltext index must specify column names".to_owned());
        };
        if prefix_len.is_some() {
            return refusal("fulltext index does not support prefix length".to_owned());
        }
        if *desc {
            return refusal("fulltext index does not support DESC order".to_owned());
        }
        columns.push((name, parsers));
    }
    if columns.is_empty() {
        return refusal("fulltext index must specify at least one column".to_owned());
    }
    let has_column_parsers = columns.iter().any(|(_, parsers)| !parsers.is_empty());
    if has_column_parsers && shared_parser.is_some() {
        return refusal("fulltext index cannot mix index-level and column-level parser definitions".to_owned());
    }
    let shared_parser = match shared_parser {
        Some(parser) => std::borrow::Cow::Borrowed(parser),
        None => std::borrow::Cow::Owned(tidb_ast::FullTextParserSpec::of_type(full_text_parser_type::STANDARD_V1)),
    };
    if !has_column_parsers {
        // A bad index-level parser is refused before the columns are read.
        crate::index::build_full_text_index_field_option(&shared_parser)
            .map_err(DdlAdmissionError::from_mysql_error)?;
    }

    let mut seen_columns = std::collections::HashSet::with_capacity(columns.len());
    let mut index_fields = Vec::with_capacity(columns.len());
    for (name, parsers) in columns {
        let name_l = tidb_hack::go_to_lower(name);
        if !seen_columns.insert(name_l.clone()) {
            return refusal(format!("duplicate fulltext index column {name}"));
        }
        let Some(column) = find_column_by_name(&name_l, table) else {
            return Err(DdlAdmissionError::from_terror(
                &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                    .gen_with_stack_by_args(&[name_l.into(), table.name.original().into()]),
            ));
        };
        let column = column.read();
        let parsers = if has_column_parsers {
            parsers.as_slice()
        } else {
            std::slice::from_ref(shared_parser.as_ref())
        };
        if parsers.is_empty() {
            return refusal("every fulltext index column must specify at least one parser".to_owned());
        }
        for (index, parser) in parsers.iter().enumerate() {
            if parser.parser_type == full_text_parser_type::INVALID {
                return refusal("fulltext index must specify a valid parser".to_owned());
            }
            crate::index::check_full_text_parser_column_type(&column, &parser.parser_type)
                .map_err(DdlAdmissionError::from_mysql_error)?;
            if parsers[..index].iter().any(|seen| seen.parser_type == parser.parser_type) {
                return refusal(format!(
                    "duplicate fulltext parser {} for column {}",
                    full_text_parser_sql_name(&parser.parser_type),
                    column.name.original()
                ));
            }
            index_fields.push(tidb_model::index::FullTextIndexFieldInfo {
                column_id: column.id,
                index_field_option: crate::index::build_full_text_index_field_option(parser)
                    .map_err(DdlAdmissionError::from_mysql_error)?,
            });
        }
    }
    Ok(tidb_model::index::FullTextIndexInfo {
        parser_type: if has_column_parsers {
            String::new()
        } else {
            shared_parser.parser_type.clone()
        },
        index_fields: Some(index_fields),
    })
}

/// Go `findColumnByName`.
fn find_column_by_name(
    name_l: &str,
    table: &TableInfo,
) -> Option<GoShared<tidb_model::column::ColumnInfo>> {
    table
        .columns
        .iter_deref()
        .find(|column| column.read().name.lowercase() == name_l)
}

/// What Go's `build{Vector,Inverted,FullText}InfoWithCheck` leave behind: the
/// index's own info and its one key part as `buildIndexColumns` then reads it.
#[derive(Clone, Debug, Default)]
pub struct ColumnarInfo {
    /// Go `IndexInfo.VectorInfo`.
    pub vector_info: Option<tidb_model::index::VectorIndexInfo>,
    /// Go `IndexInfo.InvertedInfo`.
    pub inverted_info: Option<tidb_model::index::InvertedIndexInfo>,
    /// Go `IndexInfo.FullTextInfo`.
    pub full_text_info: Option<tidb_model::index::FullTextIndexInfo>,
    /// Go `restoreFuncCall` of a vector index's distance function.
    pub func_expr: String,
    /// Go `idxPart.Column.Name`.
    pub column: CiString,
    /// Go `idxPart.Length`.
    pub length: i64,
    /// Go `idxPart.Desc`.
    pub desc: bool,
}

/// Go `buildVectorInfoWithCheck`.
fn build_vector_info_with_check(parts: &[IndexPart], table: &TableInfo) -> Refusal<ColumnarInfo> {
    let refusal = |message: String| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_VECTOR_INDEX.fast_gen_by_args(&[message.into()]),
        ))
    };
    let [part] = parts else {
        return refusal("unsupported no function".to_owned());
    };
    let (name, args, desc) = match part {
        IndexPart::Expr {
            expr: tidb_ast::Expr::Func { name, args, .. },
            desc,
        } => (name, args, *desc),
        // Go prints its expression node with `%v`; the SQL is what this
        // node can say of it.
        IndexPart::Expr { expr, .. } => {
            return refusal(format!("unsupported function: {}", expr.restore()))
        }
        IndexPart::Column { .. } => return refusal("unsupported function: <nil>".to_owned()),
    };
    let Some(distance_metric) =
        tidb_model::index::indexable_fn_name_to_distance_metric(&tidb_hack::go_to_lower(name))
    else {
        return refusal("currently only L2 and Cosine distance is indexable".to_owned());
    };
    let column_name = match args.first() {
        Some(tidb_ast::Expr::Column(path)) => path.last().map(ToString::to_string).unwrap_or_default(),
        Some(other) => {
            return refusal(format!("unsupported function args: {}", other.restore()))
        }
        None => return refusal("unsupported function args: <nil>".to_owned()),
    };
    let Some(column) = find_column_by_name(&tidb_hack::go_to_lower(&column_name), table) else {
        return Err(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                .gen_with_stack_by_args(&[column_name.into(), table.name.original().into()]),
        ));
    };
    let column = column.read();
    // check duplicated function on the same column
    for index in table.indices.iter_deref() {
        let index = index.read();
        let Some(vector_info) = index.vector_info.as_ref() else {
            continue;
        };
        if index.find_column_by_name(column.name.lowercase()).is_none() {
            continue;
        }
        if vector_info.read().distance_metric == distance_metric {
            return Err(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack(format!(
                    "vector index {} function {} already exist on column {}",
                    index.name.original(),
                    name,
                    column.name.original()
                )),
            ));
        }
    }
    if column.field_type.flen() <= 0 {
        return Err(DdlAdmissionError::plain(
            "add vector index can only be defined on fixed-dimension vector columns",
        ));
    }
    // Go `restoreFuncCall`.
    let IndexPart::Expr { expr, .. } = part else {
        unreachable!("the part is a function call")
    };
    let func_expr = expr.restore_with_flags(
        tidb_parser_format::RestoreFlags::STRING_SINGLE_QUOTES
            | tidb_parser_format::RestoreFlags::KEYWORD_LOWERCASE
            | tidb_parser_format::RestoreFlags::NAME_BACK_QUOTES
            | tidb_parser_format::RestoreFlags::SPACES_AROUND_BINARY_OPERATION,
    );
    Ok(ColumnarInfo {
        vector_info: Some(tidb_model::index::VectorIndexInfo {
            kind: tidb_model::index::VECTOR_INDEX_KIND_HNSW.to_owned(),
            dimension: column.field_type.flen() as u64,
            distance_metric: distance_metric.to_owned(),
        }),
        func_expr,
        column: column.name.clone(),
        length: UNSPECIFIED_LENGTH,
        desc,
        ..ColumnarInfo::default()
    })
}

/// Go `buildInvertedInfoWithCheck`.
fn build_inverted_info_with_check(
    parts: &[IndexPart],
    table: &TableInfo,
) -> Refusal<ColumnarInfo> {
    let refusal = |message: &str| {
        Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen_by_args(&[message.into()]),
        ))
    };
    let [part] = parts else {
        return refusal("only support one column");
    };
    let IndexPart::Column { name, desc, .. } = part else {
        return refusal("unsupported no column");
    };
    let Some(column) = find_column_by_name(&tidb_hack::go_to_lower(name), table) else {
        return Err(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                .gen_with_stack_by_args(&[name.clone().into(), table.name.original().into()]),
        ));
    };
    let column = column.read();
    // check duplicated columnar index on the same column
    for index in table.indices.iter_deref() {
        let index = index.read();
        if index.inverted_info.is_none()
            || index.find_column_by_name(column.name.lowercase()).is_none()
        {
            continue;
        }
        if index.tp == IndexType::INVERTED {
            return Err(DdlAdmissionError::from_terror(
                &tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack(format!(
                    "inverted columnar index {} already exist on column {}",
                    index.name.original(),
                    column.name.original()
                )),
            ));
        }
    }
    Ok(ColumnarInfo {
        inverted_info: tidb_model::index::field_type_to_inverted_index_info(
            &column.field_type,
            column.id,
        ),
        column: column.name.clone(),
        length: UNSPECIFIED_LENGTH,
        desc: *desc,
        ..ColumnarInfo::default()
    })
}

/// Go `createColumnarIndex`'s and `BuildIndexInfo`'s switch over the columnar
/// index type: the type's `build*InfoWithCheck`.
///
/// # Errors
/// What Go's three builders refuse.
pub fn build_columnar_info_with_check(
    columnar_index_type: ColumnarIndexType,
    parts: &[IndexPart],
    full_text_parser: Option<&tidb_ast::FullTextParserSpec>,
    table: &TableInfo,
) -> Refusal<ColumnarInfo> {
    match columnar_index_type {
        ColumnarIndexType::VECTOR => build_vector_info_with_check(parts, table),
        ColumnarIndexType::INVERTED => build_inverted_info_with_check(parts, table),
        _ => {
            let full_text_info = build_full_text_info_with_check(parts, full_text_parser, table)?;
            let Some(IndexPart::Column { name, .. }) = parts.first() else {
                unreachable!("a full-text index names its columns")
            };
            Ok(ColumnarInfo {
                full_text_info: Some(full_text_info),
                column: CiString::from(name.as_str()),
                length: UNSPECIFIED_LENGTH,
                desc: false,
                ..ColumnarInfo::default()
            })
        }
    }
}

/// Go `checkTableTypeForColumnarIndex`.
pub fn check_table_type_for_columnar_index(tbl_info: &TableInfo) -> Refusal<()> {
    let refusal = |terror: tidb_terror::TerrorError| Err(DdlAdmissionError::from_terror(&terror));
    if tbl_info.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return refusal(
            tidb_dbterror::ERR_OPT_ON_CACHE_TABLE
                .gen_with_stack_by_args(&["create columnar index".into()]),
        );
    }
    if tbl_info.temp_table_type != tidb_model::TempTableType::NONE {
        return refusal(
            tidb_dbterror::ERR_OPT_ON_TEMPORARY_TABLE.fast_gen_by_args(&["columnar index".into()]),
        );
    }
    if tbl_info.get_partition_info().is_some() {
        return refusal(
            tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                .fast_gen_by_args(&["unsupported partition table".into()]),
        );
    }
    if tbl_info
        .tiflash_replica
        .as_ref()
        .is_none_or(|replica| replica.read().count == 0)
    {
        return refusal(tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen_by_args(&[
            "columnar replica must exist to create vector index, columnar index or fulltext index"
                .into(),
        ]));
    }
    Ok(())
}

/// Go `checkColumnarIndexIfNeedTiFlashReplica`. `tiflash_stores` is Go's
/// `infoschema.GetTiFlashStoreCount(store)`, `None` for Go's nil store.
fn check_columnar_index_if_need_tiflash_replica(
    tiflash_stores: Option<&dyn Fn() -> Result<u64, String>>,
    db_name: &str,
    tbl_info: &mut TableInfo,
) -> Refusal<()> {
    if !tbl_info
        .indices
        .iter_deref()
        .any(|index| index.read().is_columnar_index())
    {
        return Ok(());
    }
    let Some(tiflash_stores) = tiflash_stores else {
        return Err(DdlAdmissionError::plain("the store is nil"));
    };
    crate::ddl_executor::is_table_tiflash_supported(db_name, tbl_info)
        .map_err(default_admission_error)?;
    if tbl_info
        .tiflash_replica
        .as_ref()
        .is_none_or(|replica| replica.read().count == 0)
    {
        if tidb_config::config_tree::config::get_global_config()
            .cse
            .is_tiflash_enabled()
        {
            let replicas = tiflash_stores().map_err(DdlAdmissionError::plain)?;
            if replicas == 0 {
                return Err(DdlAdmissionError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                        .fast_gen_by_args(&["unsupported TiFlash store count is 0".into()]),
                ));
            }
        }
        // Always try to set to 1 as the default replica count.
        tbl_info.tiflash_replica = Some(GoShared::new(tidb_model::table::TiFlashReplicaInfo {
            count: 1,
            location_labels: tidb_model::serde_helpers::GoValueSlice::allocated(Vec::new()),
            ..Default::default()
        }));
    }
    check_table_type_for_columnar_index(tbl_info)
}

/// Go `checkColumnAttributes(colName, specNewColumn.Tp)` of a column to be
/// added; `built_type` is a type Go's internal callers build already
/// (`ast.ColumnDef.Tp`, ALTER MATERIALIZED VIEW LOG ADD COLUMN), which the
/// declared one then does not override.
///
/// # Errors
///
/// What `checkColumnAttributes` refuses.
pub fn check_new_column_attributes(
    tb_info: &TableInfo,
    column: &ColumnDef,
    built_type: Option<&FieldType>,
) -> Refusal<()> {
    match built_type {
        Some(built) => check_column_attributes(&column.name, built),
        None => check_column_attributes(
            &column.name,
            &build_field_type(&column.name, &column.ty, &tb_info.charset, &tb_info.collate)?,
        ),
    }
}

/// Go `CreateNewColumn`.
///
/// # Errors
///
/// What Go refuses of the column's options, and then of its definition.
pub fn create_new_column(
    context: &tidb_metabuild::Context,
    schema: &str,
    tb_info: &TableInfo,
    column: &ColumnDef,
    built_type: Option<&FieldType>,
    position: &tidb_ast::ColumnPosition,
    enable_check_constraint: bool,
) -> Refusal<ColumnInfo> {
    for option in &column.options {
        // A default that calls one of these would give the existing rows a
        // value no replica can reproduce.
        let mut expr = match option {
            ColumnOption::Generated { expression, stored, .. } => {
                crate::generated_column::check_new_generated_column(
                    context, schema, tb_info, column, expression, *stored, position,
                )?;
                continue;
            }
            ColumnOption::Default(expr) => expr,
            _ => continue,
        };
        while let Expr::Paren(inner) = expr {
            expr = inner.as_ref();
        }
        let Expr::Func { name, .. } = expr else {
            continue;
        };
        match name.to_ascii_lowercase().as_str() {
            "nextval" => {
                return Err(default_admission_error(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_dbterror::ERR_ADD_COLUMN_WITH_SEQUENCE_AS_DEFAULT
                            .gen_with_stack_by_args(&[(column.name.clone())
                                .to_string()
                                .into()]),
                    ),
                ));
            }
            "rand" | "uuid" | "uuid_to_bin" | "replace" | "upper" => {
                return Err(default_admission_error(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_dbterror::ERR_BINLOG_UNSAFE_SYSTEM_FUNCTION
                            .gen_with_stack_by_args(&[]),
                    ),
                ));
            }
            _ => {}
        }
    }
    let public = tb_info.columns.iter_deref().filter(|col| col.read().state == SchemaState::PUBLIC).count();
    let (mut info, _constraints) = build_column_and_constraint(
        context,
        public,
        column,
        built_type,
        None,
        &tb_info.charset,
        &tb_info.collate,
        enable_check_constraint,
    )?;
    // Go ignores every constraint returned here: the executor's
    // `checkUnsupportedColumnConstraint` refused the key options, and an
    // inline CHECK or REFERENCES is not persisted by ADD COLUMN.
    stamp_origin_default(&mut info, context, true)?;
    Ok(info)
}

/// Go `GetModifiableColumnJob`'s new column before any of its options:
/// `checkColumnAttributes` over the declared type, `table.ToColumn`, then
/// `ProcessColumnCharsetAndCollation` against the table's pair. The caller
/// gives it the old column's id, offset, state, origin default, version and
/// index flags, then runs [`process_modify_column_options`].
pub fn new_modified_column(
    column: &ColumnDef,
    table_charset: &str,
    table_collate: &str,
    context: &tidb_metabuild::Context,
) -> Refusal<ColumnInfo> {
    let field_type = build_column_field_type(column, table_charset, table_collate, context)?;
    check_column_attributes(&column.name, &field_type)?;
    Ok(ColumnInfo {
        id: 0,
        name: CiString::from(column.name.as_str()),
        offset: 0,
        origin_default_value: GoAny::nil(),
        origin_default_value_bit: Default::default(),
        default_value: GoAny::nil(),
        default_value_bit: Default::default(),
        default_is_expr: false,
        generated_expr_string: String::new(),
        generated_stored: false,
        dependences: GoStringSet::default(),
        field_type,
        changing_field_type: None,
        state: SchemaState::PUBLIC,
        comment: String::new(),
        hidden: false,
        change_state_info: None,
        version: CURR_LATEST_COLUMN_INFO_VERSION,
    })
}

/// Go `ProcessModifyColumnOptions` (`pkg/ddl/modify_column.go:2297`): the
/// options of a MODIFY / CHANGE COLUMN definition applied to `info`, which
/// already carries the old column's index flags (and NOT NULL for a primary
/// key), in source order, then `processAndCheckDefaultValueAndColumn` with no
/// outer primary key: `processDefaultValue`, `processColumnFlags`,
/// `checkPriKeyConstraint`, `checkColumnValueConstraint` and
/// `checkDefaultValue`.
///
/// Unlike CREATE's `columnDefToCol`, a key, a reference or a check is refused
/// here, AUTO_INCREMENT only stamps its flag, and neither DEFAULT nor NULL
/// drops `ON UPDATE`.
///
/// `original_expr` is the modified column's
/// stored generated expression (`GetModifiableColumnJob`), empty otherwise.
pub fn process_modify_column_options(
    info: &mut ColumnInfo,
    column: &ColumnDef,
    context: &tidb_metabuild::Context,
    original_expr: &str,
) -> Refusal<()> {
    let name = info.name.original().to_owned();
    // Go `ErrUnsupportedModifyColumn.GenWithStackByArgs(reason)`.
    let unsupported = |reason: &str| {
        DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_MODIFY_COLUMN
                .gen_with_stack_by_args(&[reason.into()]),
        )
    };
    let mut field_type = info.field_type.clone();
    let mut staged_default = None;
    let mut set_on_update_now = false;
    let mut has_null_flag = false;
    for option in &column.options {
        match option {
            ColumnOption::Default(expr) => {
                staged_default = Some(stage_column_default(&name, &field_type, expr, context)?);
            }
            ColumnOption::Comment(comment) => set_column_comment(context, info, comment)?,
            ColumnOption::NotNull => field_type.add_flags(FieldTypeFlags::NOT_NULL),
            ColumnOption::Null => {
                has_null_flag = true;
                field_type.del_flag(FieldTypeFlags::NOT_NULL);
            }
            ColumnOption::AutoIncrement => field_type.add_flags(FieldTypeFlags::AUTO_INCREMENT),
            // `ErrUnsupportedModifyColumn.GenWithStack(...)`: the reason is
            // the whole message.
            ColumnOption::InlineKey(key) => {
                let constraint = match key.kind {
                    InlineKeyKind::Primary { .. } => "PRIMARY KEY",
                    InlineKeyKind::Unique => "UNIQUE KEY",
                };
                return Err(DdlAdmissionError::from_terror(
                    &tidb_dbterror::ERR_UNSUPPORTED_MODIFY_COLUMN.gen_with_stack(
                        format!("can't change column constraint ({constraint})"),
                    ),
                ));
            }
            ColumnOption::OnUpdate(expr) => {
                // Go `ErrInvalidOnUpdate` (1294), for the type and then for
                // the expression.
                if !matches!(
                    field_type.code(),
                    FieldTypeCode::Timestamp | FieldTypeCode::Datetime
                ) || !tidb_expr::is_valid_current_timestamp_expr(expr, Some(&field_type))
                {
                    return Err(DdlAdmissionError::from_terror(
                        &tidb_dbterror::ERR_INVALID_ON_UPDATE
                            .gen_with_stack_by_args(&[name.into()]),
                    ));
                }
                field_type.add_flags(FieldTypeFlags::ON_UPDATE_NOW);
                set_on_update_now = true;
            }
            // Go records the expression text and the names it reads only;
            // `checkModifyGeneratedColumn` judges them against the table
            // afterwards.
            ColumnOption::Generated {
                expression, stored, ..
            } => {
                let charset = context.get_expr_ctx().get_charset_info().0;
                info.generated_expr_string =
                    expression.restore_with_flags_and_string_charset(tidb_table::generated_column::generated_restore_flags(), charset);
                // Go `processModifyColumnOptions` (3189a0ef128): an unchanged
                // legacy definition keeps its omitted WEEK modes; any other
                // captures the session's.
                if info.generated_expr_string != original_expr {
                    info.generated_expr_string = crate::generated_column::normalize_generated_column_week_mode(
                        context.get_expr_ctx().get_eval_ctx().default_week_format(),
                        expression,
                    )
                    .restore_with_flags_and_string_charset(tidb_table::generated_column::generated_restore_flags(), charset);
                }
                info.generated_stored = *stored;
                // Go `FindColumnNamesInExpr`, keyed by `Name.L`: no qualifier
                // check here (`checkModifyGeneratedColumn`'s rule 4 makes it).
                let (_, dependences) =
                    crate::generated_column::find_depended_column_names("", "", column)
                        .map_err(default_admission_error)?;
                info.dependences = GoStringSet::default();
                for dependency in dependences {
                    info.dependences.insert(dependency);
                }
            }
            ColumnOption::Collate(collate) => field_type.set_collation_name(collate.clone()),
            ColumnOption::Reference(_) => return Err(unsupported("can't modify with references")),
            ColumnOption::Check(_) => return Err(unsupported("can't modify with check")),
            ColumnOption::Srid(_) => {
                // A geometry column was refused with its attributes.
                if field_type.code() != FieldTypeCode::Geometry {
                    return Err(DdlAdmissionError::from_terror(
                        &tidb_dbterror::ERR_WRONG_USAGE.gen_with_stack_by_args(&[
                            "SRID".into(),
                            "non-geometry column".into(),
                        ]),
                    ));
                }
            }
            // Handled by `checkAutoRandom` later.
            ColumnOption::AutoRandom(_) => {}
            // Go's default arm names the `ast.ColumnOptionType` number.
            ColumnOption::ColumnFormat(_) => {
                return Err(unsupported("unknown column option type: 14"))
            }
            ColumnOption::Storage(_) => return Err(unsupported("unknown column option type: 15")),
            ColumnOption::SecondaryEngineAttribute(_) => {
                return Err(unsupported("unknown column option type: 17"))
            }
            ColumnOption::MariaDbRowStart => {
                return Err(unsupported("unknown column option type: 18"))
            }
            ColumnOption::MariaDbRowEnd => {
                return Err(unsupported("unknown column option type: 19"))
            }
        }
    }

    process_and_check_default_value_and_column(
        context,
        info,
        field_type,
        staged_default,
        None,
        set_on_update_now,
        has_null_flag,
    )
}

/// Go `GetModifiableColumnJob`: once a MODIFY / CHANGE may change the
/// column's data, `generateOriginDefaultValue(newCol, sctx, false)` gives it
/// an origin default from its new default (an expression is evaluated, with
/// no unsafe-function check); otherwise the old origin stands.
pub fn stamp_modified_origin_default(
    info: &mut ColumnInfo,
    context: &tidb_metabuild::Context,
) -> Refusal<()> {
    stamp_origin_default(info, context, false)
}

/// Go `checkDropColumnForStatePublic`: a NOT NULL column without an origin
/// default gets one -- `generateOriginDefaultValue(col, nil, true)` -- so a
/// row written while the column is write-only still reads a value.
pub fn check_drop_column_for_state_public(info: &mut ColumnInfo) -> Refusal<()> {
    if !info.get_origin_default_value().is_nil()
        || !info.field_type.has_flag(FieldTypeFlags::NOT_NULL)
    {
        return Ok(());
    }
    stamp_origin_default_without_session(info)
}

/// Go `col.SetOriginDefaultValue(generateOriginDefaultValue(col, nil, true))`:
/// with no session an expression default (other than CURRENT_TIMESTAMP)
/// gives the type's zero value instead of being evaluated.
pub fn stamp_origin_default_without_session(info: &mut ColumnInfo) -> Refusal<()> {
    let declared = info.get_default_value();
    let is_now = matches!(
        declared.view(),
        Some(tidb_model::GoAnyView::String(bytes)) if bytes.as_bytes() == b"CURRENT_TIMESTAMP"
    );
    if info.default_is_expr && !is_now {
        // With no session Go takes the zero value instead of evaluating the
        // expression.
        let mut probe = info.clone_like_go();
        probe
            .set_default_value(tidb_model::GoAny::nil())
            .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
        probe.default_is_expr = false;
        stamp_origin_default(&mut probe, &tidb_metabuild::Context::new_non_strict_context(), true)?;
        info.origin_default_value = probe.origin_default_value.clone();
        info.origin_default_value_bit = probe.origin_default_value_bit.clone();
        return Ok(());
    }
    stamp_origin_default(info, &tidb_metabuild::Context::new_non_strict_context(), true)
}

/// Go `generateOriginDefaultValue`'s `DefaultIsExpr` arm: with
/// `check_unsafe_func` only `DATE_FORMAT(NOW(), ...)` and `STR_TO_DATE` pass
/// (`ErrBinlogUnsafeSystemFunction`, 1674); the expression is then evaluated
/// once (`table.GetColDefaultValue`), cast to the column's type, and stored as
/// its `ToString` text.
fn expression_default_origin(
    info: &ColumnInfo,
    text: &str,
    context: &tidb_metabuild::Context,
    check_unsafe_func: bool,
) -> Refusal<String> {
    let lower = text.to_lowercase();
    if check_unsafe_func && !lower.contains("date_format(now(),") && !lower.contains("str_to_date")
    {
        return Err(default_admission_error(
            tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_BINLOG_UNSAFE_SYSTEM_FUNCTION
                    .gen_with_stack_by_args(&[]),
            ),
        ));
    }
    let name = info.name.original();
    let failed = |reason: String| {
        DdlAdmissionError::plain(format!(
            "the default of column {name} cannot be evaluated: {reason}"
        ))
    };
    let expression = tidb_model::generated_expr::parse_expression(text)
        .map_err(|error| failed(error.message))?;
    let rewritten = tidb_expr::column_resolver::rewrite_expr(&expression)
        .map_err(|error| failed(format!("{error:?}")))?;
    let value = tidb_expr::eval_expression_once(&rewritten, context.get_expr_ctx().get_eval_ctx())
        .map_err(|error| DdlAdmissionError::from_mysql_error(error.to_mysql_error()))?;
    if value.is_null() {
        return Ok(String::new());
    }
    // Go `generateOriginDefaultValue` -> `table.GetColDefaultValue`
    // (`getColDefaultExprValue`): `CastColumnValue` under the build
    // context's type flags, SQL mode and location, so a value the column
    // cannot hold fails with the cast's own error (`handleZeroDatetime`'s
    // 1292 for a DATE, `ErrTruncated` for an ENUM / SET).
    let eval_ctx = context.get_expr_ctx().get_eval_ctx();
    let cast_ctx = tidb_tblctx::StaticMutateContext::for_reorg_meta(
        context.get_sql_mode().0,
        eval_ctx.time_zone(),
    );
    let value = tidb_table::column::cast_table_value_with_flags(
        value,
        &info.field_type,
        name,
        &cast_ctx,
        eval_ctx.type_ctx_flags(),
        false,
    )
    .map_err(|error| DdlAdmissionError::from_mysql_error(error.to_mysql_error()))?;
    let bytes = value
        .to_bytes()
        .map_err(|error| failed(error.to_string()))?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// The statement's timestamp as Go's `generateOriginDefaultValue` renders
/// it for a `CURRENT_TIMESTAMP` origin default: UTC for TIMESTAMP, the
/// session zone's wall clock for DATETIME. A context without a statement
/// clock reads the wall clock, as Go's `ctx == nil` arm does.
fn statement_instant_text(
    context: &tidb_metabuild::Context,
    time_type: tidb_datatype::TimeType,
    decimal: i64,
) -> String {
    let context = context.get_expr_ctx().get_eval_ctx();
    let mut zone = tidb_exprctx::Columns::time_zone(context);
    let clock = tidb_exprctx::Columns::now(context).unwrap_or_else(|| tidb_tblctx::resolve_statement_clock(None, &zone));
    if time_type == tidb_datatype::TimeType::Timestamp {
        zone = tidb_datatype::SessionTimeZone::utc();
    }
    tidb_expr::clock_word_value(b"CURRENT_TIMESTAMP", Some(clock), &zone, time_type, decimal.clamp(0, 6))
        .expect("the statement's calendar date is a valid time")
        .to_string()
}

/// Go `generateOriginDefaultValue` over a column just built, under the
/// statement's context; `check_unsafe_func` is ADD COLUMN's, which refuses an
/// expression default whose value would differ on a replica.
fn stamp_origin_default(
    info: &mut ColumnInfo,
    context: &tidb_metabuild::Context,
    check_unsafe_func: bool,
) -> Refusal<()> {
    // Go `generateOriginDefaultValue`: the value a row written BEFORE this
    // column reports. The declared default when there is one; the type's
    // zero value for NOT NULL without one; nothing for a nullable
    // defaultless column, whose absent value IS NULL.
    let declared = info.get_default_value();
    let origin: Option<String> = if !declared.is_nil() {
        let text = match declared.view() {
            Some(tidb_model::GoAnyView::String(bytes)) => {
                String::from_utf8_lossy(bytes.as_bytes()).into_owned()
            }
            Some(tidb_model::GoAnyView::Int(value)) => value.to_string(),
            Some(tidb_model::GoAnyView::Uint(value)) => value.to_string(),
            Some(tidb_model::GoAnyView::Float(value)) => value.to_string(),
            _ => {
                return Err(DdlAdmissionError::unsupported(
                    "ADD COLUMN with a non-literal default waits on its DDL course",
                ))
            }
        };
        // The word itself is the origin default of any other type.
        let stamped = if text == "CURRENT_TIMESTAMP" {
            match info.field_type.code() {
                FieldTypeCode::Timestamp => Some(tidb_datatype::TimeType::Timestamp),
                FieldTypeCode::Datetime => Some(tidb_datatype::TimeType::DateTime),
                _ => None,
            }
        } else {
            None
        };
        if let Some(time_type) = stamped {
            // Go `generateOriginDefaultValue` stamps the statement's
            // timestamp once, at DDL time (`GetStmtTimestamp`, so a session
            // `@@timestamp` applies): existing rows report the moment the
            // column was added, while the DECLARED default stays the word
            // CURRENT_TIMESTAMP for every later INSERT to evaluate. TIMESTAMP
            // stores the UTC wall clock, DATETIME the session zone's, at the
            // column's fsp (`types.NewTime(FromGoTime(t), tp, decimal)`).
            Some(statement_instant_text(
                context,
                time_type,
                info.field_type.decimal(),
            ))
        } else if info.default_is_expr && text != "CURRENT_TIMESTAMP" {
            Some(expression_default_origin(
                info,
                &text,
                context,
                check_unsafe_func,
            )?)
        } else {
            // Go stores the declared value itself: a BIT literal's bytes are
            // not UTF-8, and decoding them lossily corrupted the backfill.
            if let Some(tidb_model::GoAnyView::String(bytes)) = declared.view() {
                info.set_origin_default_value(ColumnDefaultValue::string_bytes(
                    bytes.as_bytes().to_vec(),
                ))
                .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
                return Ok(());
            }
            Some(text)
        }
    } else if info.field_type.has_flag(FieldTypeFlags::NOT_NULL) {
        // Go `generateOriginDefaultValue`: an ENUM takes its first element,
        // every other type `table.GetZeroValue(col).ToString()`.
        let field_type = &info.field_type;
        Some(match field_type.code() {
            FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Year
            | FieldTypeCode::Float
            | FieldTypeCode::Double
            | FieldTypeCode::NewDecimal => "0".to_owned(),
            // A fixed-width BINARY(n) zero value is n zero bytes.
            FieldTypeCode::String
                if field_type.flen() > 0 && field_type.charset_name() == "binary" =>
            {
                "\0".repeat(field_type.flen() as usize)
            }
            FieldTypeCode::String
            | FieldTypeCode::Varchar
            | FieldTypeCode::VarString
            | FieldTypeCode::TinyBlob
            | FieldTypeCode::Blob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob => String::new(),
            FieldTypeCode::Duration => "00:00:00".to_owned(),
            FieldTypeCode::Date => "0000-00-00".to_owned(),
            FieldTypeCode::Datetime | FieldTypeCode::Timestamp => "0000-00-00 00:00:00".to_owned(),
            // `ZeroBinaryLiteral` and `Set{}` print as nothing.
            FieldTypeCode::Bit | FieldTypeCode::Set => String::new(),
            // `types.ParseEnumValue(col.GetElems(), 1)`.
            FieldTypeCode::Enum => field_type
                .elems()
                .snapshot()
                .first()
                .map(|element| element.to_utf8_lossy_go())
                .ok_or_else(|| {
                    DdlAdmissionError::plain("an ENUM column with no element has no first value")
                })?,
            FieldTypeCode::Json => "null".to_owned(),
            FieldTypeCode::VectorFloat32 => "[]".to_owned(),
            // An empty `Datum` prints as nothing.
            _ => String::new(),
        })
    } else {
        None
    };
    match origin {
        Some(origin) => info
            .set_origin_default_value(ColumnDefaultValue::str(&origin))
            .map_err(|error| DdlAdmissionError::plain(error.to_string()))?,
        // Go `SetOriginDefaultValue(nil)`: a MODIFY that copied the old
        // column's origin default clears it.
        None => info.origin_default_value = GoAny::nil(),
    }
    Ok(())
}

/// Go `buildColumnAndConstraint`'s type steps for a column whose type is
/// already built and which declares no options: the type's own charset and
/// collation (`getCharsetAndCollateInColumnDef`) resolved against the
/// table's, `OverwriteCollationWithBinaryFlag`, `setCharsetCollationFlenDecimal`
/// with its closing `checkTooBigFieldLengthAndTryAutoConvert`, and
/// `decodeEnumSetBinaryLiteralToUTF8`.
fn built_column_field_type(
    name: &str,
    mut field_type: FieldType,
    table_charset: &str,
    table_collate: &str,
    context: &tidb_metabuild::Context,
) -> Refusal<FieldType> {
    let default_utf8mb4_coll = context.get_default_collation_for_utf8mb4();
    let declared_charset = field_type.charset_name();
    let declared_collate = field_type.collation_name();
    let collation = if !declared_charset.is_empty() && declared_collate.is_empty() {
        crate::column_types::get_default_collation_ref(declared_charset, default_utf8mb4_coll)
            .map_err(default_admission_error)?
    } else {
        Cow::Borrowed(declared_collate)
    };
    let (charset, mut collate) = crate::column_types::resolve_charset_collation_ref(
        &[(declared_charset, &collation), (table_charset, table_collate)],
        default_utf8mb4_coll,
    )
    .map_err(default_admission_error)?;
    // Go ignores the binary flag when both names are declared on the type.
    let ignore_binary_flag = !declared_charset.is_empty() && !declared_collate.is_empty();
    if !ignore_binary_flag && field_type.code().is_string() && field_type.has_flag(FieldTypeFlags::BINARY) {
        if let Ok(default) = crate::column_types::get_default_collation_ref(&charset, default_utf8mb4_coll) {
            collate = default;
        }
    }
    crate::column_field_type::set_charset_collation_flen_decimal(&mut field_type, &charset, &collate)
        .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
    if let Some(warning) =
        check_too_big_field_length_and_try_auto_convert(&mut field_type, name, context.get_sql_mode().has_strict_mode())?
    {
        context.append_warning(WarnErr::Terror(tidb_dbterror::ERR_AUTO_CONVERT.generate(warning)));
    }
    crate::column_field_type::decode_enum_set_binary_literal_to_utf8(&mut field_type);
    Ok(field_type)
}

/// A column definition's type as Go settles it before any option is applied:
/// `getCharsetAndCollateInColumnDef`, `ResolveCharsetCollation` and
/// `OverwriteCollationWithBinaryFlag` over the table's pair, the type with its
/// flen and decimal (`setCharsetCollationFlenDecimal`, which also turns a
/// too-long VARCHAR into a TEXT outside strict mode).
fn build_column_field_type(
    column: &ColumnDef,
    table_charset: &str,
    table_collate: &str,
    context: &tidb_metabuild::Context,
) -> Refusal<FieldType> {
    let name = &column.name;
    // Go `buildColumnAndConstraint`: `getCharsetAndCollateInColumnDef`, then
    // `ResolveCharsetCollation` over the column's pair and the table's, then
    // `OverwriteCollationWithBinaryFlag`.
    let default_utf8mb4_coll = context.get_default_collation_for_utf8mb4();
    let (chs, coll) =
        crate::column_types::get_charset_and_collate_in_column_def(column, default_utf8mb4_coll)
            .map_err(default_admission_error)?;
    let (charset, collate) = crate::column_types::resolve_charset_collation_ref(
        &[(&chs, &coll), (table_charset, table_collate)],
        default_utf8mb4_coll,
    )
    .map_err(default_admission_error)?;
    let collate = crate::column_types::binary_flag_collation(column, &charset, default_utf8mb4_coll)
        .unwrap_or(collate);

    // `build_field_type` is what actually stamps `binary`/`binary` on a type
    // that carries no charset, so the resolved pair above is only an input.
    let mut field_type = build_field_type(name, &column.ty, &charset, &collate)?;
    if let Some(warning) =
        check_too_big_field_length_and_try_auto_convert(&mut field_type, name, context.get_sql_mode().has_strict_mode())?
    {
        context.append_warning(WarnErr::Terror(
            tidb_dbterror::ERR_AUTO_CONVERT.generate(warning),
        ));
    }
    Ok(field_type)
}

/// Go `buildColumnsAndConstraints` deprecates an integer display width
/// (`ErrWarnDeprecatedIntegerDisplayWidth`, 1681), warned even when the width
/// equals the type's default (`int(11)`); the `tinyint(1)` boolean convention
/// is the one exemption.
///
/// `built_type` is the column's type where it is already built.
pub(crate) fn warn_deprecated_integer_display_width(
    column: &ColumnDef,
    built_type: Option<&FieldType>,
    context: &tidb_metabuild::Context,
) {
    // Go `types.TiDBStrictIntegerDisplayWidth`.
    if !tidb_datatype::strict_integer_display_width() {
        return;
    }
    let (code, width) = match built_type {
        Some(built) => (built.code(), (built.flen() != UNSPECIFIED_LENGTH).then(|| built.flen())),
        None => (
            column.ty.type_code().unwrap_or(FieldTypeCode::Null),
            match column.ty.args.as_slice() {
                [tidb_ast::ColumnTypeArg::Text(text)] => text.parse().ok(),
                _ => None,
            },
        ),
    };
    let deprecated = match code {
        FieldTypeCode::Tiny => width.is_some_and(|width| width != 1),
        FieldTypeCode::Short | FieldTypeCode::Int24 | FieldTypeCode::Long | FieldTypeCode::LongLong => width.is_some(),
        _ => false,
    };
    if deprecated {
        context.append_warning(WarnErr::Terror(
            tidb_dbterror::ERR_WARN_DEPRECATED_INTEGER_DISPLAY_WIDTH.clone(),
        ));
    }
}

/// Go `checkColumnAttributes`, which ADD COLUMN and MODIFY COLUMN run on the
/// declared type and CREATE TABLE on the whole table
/// ([`check_table_info_valid_extra`]).
fn check_column_attributes(name: &str, field_type: &FieldType) -> Refusal<()> {
    crate::column_field_type::check_column_attributes(field_type)
        .map_err(|error| DdlAdmissionError::from_mysql_error(error.refusal(name)))
}

/// Go `buildColumnAndConstraint`: the column, and the constraints its options
/// stand for.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_column_and_constraint<'a>(
    context: &tidb_metabuild::Context,
    offset: usize,
    column: &'a ColumnDef,
    built_type: Option<&FieldType>,
    out_pri_key_constraint: Option<&Constraint<'_>>,
    table_charset: &str,
    table_collate: &str,
    enable_check_constraint: bool,
) -> Refusal<(ColumnInfo, Vec<Constraint<'a>>)> {
    let name = &column.name;
    // Go `buildColumnAndConstraint`: the hidden handle's name is reserved.
    let column_name = CiString::from(name.as_str());
    if column_name.lowercase() == "_tidb_rowid" {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_WRONG_COLUMN_NAME
                .gen_with_stack_by_args(&[column_name.lowercase().into()]),
        ));
    }
    // A table-qualified column name (`CREATE TABLE t (t.a INT)`) was judged
    // by Go's preprocess (`ErrWrongDBName` / `ErrWrongTableName`); the
    // builder then reads the bare name, as `buildColumnAndConstraint` does.

    let field_type = match built_type {
        Some(built) => built_column_field_type(&column.name, built.clone(), table_charset, table_collate, context)?,
        None => build_column_field_type(column, table_charset, table_collate, context)?,
    };
    column_def_to_col(
        context,
        offset,
        column,
        field_type,
        out_pri_key_constraint,
        enable_check_constraint,
    )
}

/// Go `columnDefToCol`, `field_type` being the settled type of the column.
fn column_def_to_col<'a>(
    context: &tidb_metabuild::Context,
    offset: usize,
    column: &'a ColumnDef,
    mut field_type: FieldType,
    out_pri_key_constraint: Option<&Constraint<'_>>,
    enable_check_constraint: bool,
) -> Refusal<(ColumnInfo, Vec<Constraint<'a>>)> {
    let name = &column.name;
    if field_type.code() == FieldTypeCode::Geometry {
        check_column_attributes(name, &field_type)?;
    }
    let mut info = ColumnInfo {
        name: CiString::from(name.as_str()),
        offset: i64::try_from(offset).expect("a column offset fits in i64"),
        state: SchemaState::PUBLIC,
        version: CURR_LATEST_COLUMN_INFO_VERSION,
        ..ColumnInfo::default()
    };
    let inline_key = |tp, option| Constraint {
        option,
        ..Constraint::new(
            tp,
            None,
            Cow::Owned(vec![IndexPart::column(name.as_str())]),
        )
    };
    let mut constraints = Vec::new();
    let mut staged_default = None;
    let mut has_null_flag = false;
    let mut set_on_update_now = false;
    for option in &column.options {
        match option {
            ColumnOption::NotNull => field_type.add_flags(FieldTypeFlags::NOT_NULL),
            ColumnOption::Null => {
                field_type.del_flag(FieldTypeFlags::NOT_NULL);
                remove_on_update_now(&mut field_type);
                has_null_flag = true;
            }
            ColumnOption::InlineKey(inline) => match inline.kind {
                InlineKeyKind::Primary { storage } => {
                    if field_type.has_flag(FieldTypeFlags::PRI_KEY) {
                        continue;
                    }
                    constraints.push(inline_key(
                        ConstraintType::PrimaryKey,
                        Some(IndexOption {
                            primary_key_tp: storage.map_or(0, tidb_ast::PrimaryKeyStorage::tp),
                            global: inline.global,
                            ..IndexOption::default()
                        }),
                    ));
                    field_type.add_flags(FieldTypeFlags::PRI_KEY | FieldTypeFlags::NOT_NULL);
                }
                // Go's arm tests `UniqueFlag` but sets `UniqueKeyFlag`, so a
                // repeated inline UNIQUE is a second constraint (`a`, `a_2`).
                InlineKeyKind::Unique => {
                    constraints.push(inline_key(
                        ConstraintType::Unique,
                        inline.global.then(|| IndexOption {
                            global: true,
                            ..IndexOption::default()
                        }),
                    ));
                    field_type.add_flags(FieldTypeFlags::UNIQUE_KEY);
                }
            },
            ColumnOption::Default(expr) => {
                staged_default = Some(stage_column_default(name, &field_type, expr, context)?);
                remove_on_update_now(&mut field_type);
            }
            ColumnOption::OnUpdate(expr) => {
                if !matches!(
                    field_type.code(),
                    FieldTypeCode::Timestamp | FieldTypeCode::Datetime
                ) {
                    // Go `ErrInvalidOnUpdate` (1294).
                    return Err(DdlAdmissionError::from_terror(
                        &tidb_dbterror::ERR_INVALID_ON_UPDATE
                            .gen_with_stack_by_args(&[name.into()]),
                    ));
                }
                if !tidb_expr::is_valid_current_timestamp_expr(expr, Some(&field_type)) {
                    return Err(DdlAdmissionError::from_terror(
                        &tidb_dbterror::ERR_INVALID_ON_UPDATE
                            .gen_with_stack_by_args(&[name.into()]),
                    ));
                }
                field_type.add_flags(FieldTypeFlags::ON_UPDATE_NOW);
                set_on_update_now = true;
            }
            // Go stamps the flags here; the allocator itself is a separate
            // meta key this builder does not own.
            ColumnOption::AutoIncrement => {
                // Go `preprocessor.checkAutoIncrementOp`: the allocator hands
                // out integers, so only a numeric column can hold one. The
                // list is Go's exactly, and it is WIDER than "integer" --
                // FLOAT and DOUBLE are in it, and captured from TiDB
                // `id DOUBLE NOT NULL AUTO_INCREMENT` really is accepted.
                //
                // Refused here rather than left to the writer: the cluster
                // tier used to refuse every AUTO_INCREMENT table for its own
                // reason, which hid this. Without the check a
                // `VARCHAR AUTO_INCREMENT` table is created and then answers
                // every INSERT with a decode failure -- a table that cannot be
                // used, reported as a success.
                if !matches!(
                    field_type.code(),
                    FieldTypeCode::Tiny
                        | FieldTypeCode::Short
                        | FieldTypeCode::Long
                        | FieldTypeCode::Float
                        | FieldTypeCode::Double
                        | FieldTypeCode::LongLong
                        | FieldTypeCode::Int24
                ) {
                    // Go raises a plain `errors.Errorf` here, not a coded
                    // error, which is why TiDB answers 1105 and not 1063.
                    return Err(DdlAdmissionError::plain(format!(
                        "Incorrect column specifier for column '{name}'"
                    )));
                }
                field_type.add_flags(FieldTypeFlags::AUTO_INCREMENT | FieldTypeFlags::NOT_NULL);
            }
            ColumnOption::Srid(_) => {
                // A geometry column was refused with its attributes.
                if field_type.code() != FieldTypeCode::Geometry {
                    return Err(DdlAdmissionError::from_terror(
                        &tidb_dbterror::ERR_WRONG_USAGE.gen_with_stack_by_args(&[
                            "SRID".into(),
                            "non-geometry column".into(),
                        ]),
                    ));
                }
            }
            // The persisted bit layout is validated and installed after the
            // clustered handle has been selected, because that decision is
            // part of the AUTO_RANDOM contract.
            ColumnOption::AutoRandom(_) => {}
            ColumnOption::Comment(comment) => set_column_comment(context, &mut info, comment)?,
            ColumnOption::Generated {
                expression, stored, ..
            } => {
                // Go `columnDefToCol` (3189a0ef128): the session's WEEK mode
                // is captured in the stored definition.
                let expression = &*crate::generated_column::normalize_generated_column_week_mode(
                    context.get_expr_ctx().get_eval_ctx().default_week_format(),
                    expression,
                );
                info.generated_expr_string = expression.restore_with_flags_and_string_charset(
                    tidb_table::generated_column::generated_restore_flags(),
                    context.get_expr_ctx().get_charset_info().0,
                );
                info.generated_stored = *stored;
                let (_, depend_col_names) = crate::generated_column::find_depended_column_names("", "", column)?;
                info.dependences = GoStringSet::allocated(depend_col_names);
            }
            // Already folded into the charset/collation resolution above.
            // Go `field_types.HasCharset(colDef.Tp)` is judged on the PARSED
            // type, which still carries `BinaryFlag` for a `BINARY` attribute
            // (`processColumnFlags` strips it only afterwards): a string
            // column with `BINARY COLLATE utf8_general_ci` keeps the `utf8_bin`
            // that `OverwriteCollationWithBinaryFlag` settled.
            ColumnOption::Collate(collate) => {
                let binary_modified = column.ty.binary
                    && !matches!(field_type.code(), FieldTypeCode::Enum | FieldTypeCode::Set);
                if field_type.has_charset() && !binary_modified {
                    field_type.set_collation_name(collate.clone());
                }
            }
            ColumnOption::Check(definition) => {
                if enable_check_constraint {
                    constraints.push(Constraint::check(definition, Some(name)));
                } else {
                    context.append_warning(err_check_constraint_is_off());
                }
            }
            // go `columnDefToCol` parses an inline `REFERENCES` clause and
            // never reads it (MySQL compatibility): the referenced table is
            // not opened and nothing is stored, whether or not the table
            // exists. Only the table-level `CONSTRAINT ... FOREIGN KEY`
            // spelling is honored.
            ColumnOption::Reference(_) => {}
            // Go `columnDefToCol`'s option switch has no default arm: these
            // options are parsed for MySQL compatibility and never read.
            ColumnOption::ColumnFormat(_)
            | ColumnOption::Storage(_)
            | ColumnOption::SecondaryEngineAttribute(_)
            | ColumnOption::MariaDbRowStart
            | ColumnOption::MariaDbRowEnd => {}
        }
    }

    process_and_check_default_value_and_column(
        context,
        &mut info,
        field_type,
        staged_default,
        out_pri_key_constraint,
        set_on_update_now,
        has_null_flag,
    )?;
    Ok((info, constraints))
}

/// Go `setColumnComment`.
fn set_column_comment(context: &tidb_metabuild::Context, info: &mut ColumnInfo, comment: &str) -> Refusal<()> {
    info.comment =
        crate::validate_comment_length(comment, info.name.lowercase(), crate::CommentOwner::Field, context)?;
    Ok(())
}

/// Go `processAndCheckDefaultValueAndColumn`.
fn process_and_check_default_value_and_column(
    context: &tidb_metabuild::Context,
    info: &mut ColumnInfo,
    mut field_type: FieldType,
    staged_default: Option<StagedColumnDefault>,
    out_pri_key_constraint: Option<&Constraint<'_>>,
    set_on_update_now: bool,
    has_null_flag: bool,
) -> Refusal<()> {
    let name = info.name.original().to_owned();
    let has_default_value = staged_default
        .as_ref()
        .is_some_and(StagedColumnDefault::has_default);
    process_default_value(info, &mut field_type, has_default_value, set_on_update_now);
    process_column_flags(&mut field_type);

    let has_null_default = staged_default.as_ref().is_some_and(StagedColumnDefault::has_null_default);
    check_pri_key_constraint(&name, &mut field_type, has_null_default, has_null_flag, out_pri_key_constraint)?;
    crate::column_field_type::check_column_value_constraint(&field_type)
        .map_err(|error| DdlAdmissionError::from_mysql_error(error.refusal(&name)))?;
    // Go `checkDefaultValue` sees every final flag. The staged spelling is
    // persisted only after that check succeeds.
    info.field_type = field_type;
    if let Some(staged_default) = staged_default {
        persist_column_default(&name, info, staged_default, context)?;
    }
    crate::column_field_type::check_column_field_length(&info.field_type, &name)
        .map_err(|error| DdlAdmissionError::from_terror(&error))
}

/// Go `checkPriKeyConstraint`.
fn check_pri_key_constraint(
    name: &str,
    field_type: &mut FieldType,
    has_null_default: bool,
    has_null_flag: bool,
    out_pri_key_constraint: Option<&Constraint<'_>>,
) -> Refusal<()> {
    // Primary key should not be null.
    if field_type.has_flag(FieldTypeFlags::PRI_KEY) && has_null_default {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_INVALID_DEFAULT_VALUE.gen_with_stack_by_args(&[name.into()]),
        ));
    }
    // Set primary key flag for outer primary key constraint, such as
    // `create table t1 (id int, age int, primary key(id))`. Go takes an
    // expression part for every column.
    if out_pri_key_constraint.is_some_and(|constraint| {
        constraint.keys.iter().any(|key| match key {
            IndexPart::Column { name: key, .. } => key.go_lower_eq(name),
            IndexPart::Expr { .. } => true,
        })
    }) {
        field_type.add_flags(FieldTypeFlags::PRI_KEY);
    }
    // Primary key should not be null.
    if field_type.has_flag(FieldTypeFlags::PRI_KEY) && has_null_flag {
        return Err(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_PRIMARY_CANT_HAVE_NULL.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// A generated-column DDL failure as the admission error Go reports.
pub fn generated_column_admission_error(
    error: tidb_table::generated_column::GeneratedDdlError,
) -> DdlAdmissionError {
    use tidb_table::generated_column::GeneratedDdlError;
    match error {
        // Go `checkDependedColExist` reports a key of `findDependedColumnNames`'s
        // map, which is the name's lowercase form.
        GeneratedDdlError::UnknownDependency(name) => DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_BAD_FIELD.gen_with_stack(format!(
                "Unknown column '{}' in 'generated column function'",
                tidb_hack::go_to_lower(&name)
            )),
        ),
        GeneratedDdlError::NonPrior => DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR.gen_with_stack_by_args(&[]),
        ),
        GeneratedDdlError::IllegalFunction(error) => DdlAdmissionError::from_mysql_error(error),
        GeneratedDdlError::RefAutoInc(column) => DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_GENERATED_COLUMN_REF_AUTO_INC
                .gen_with_stack_by_args(&[column.into()]),
        ),
        GeneratedDdlError::Unsupported(reason) => DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN
                .gen_with_stack_by_args(&[reason.into()]),
        ),
        GeneratedDdlError::Unbuildable(reason) => DdlAdmissionError::unsupported(reason),
        GeneratedDdlError::Eval(error) => {
            let error = error.to_mysql_error();
            DdlAdmissionError::from_mysql_error(error)
        }
    }
}

/// Go `AlterColumn` followed by `updateColumnDefaultValue`: replaces one
/// existing column's DEFAULT in place, or drops it.
///
/// `default_value` is `None` for `DROP DEFAULT`, which Go answers by storing
/// no value and setting `NoDefaultValueFlag`; anything else goes through the
/// same staging and validation the column's own definition went through, so
/// an `ALTER` and a `CREATE` cannot disagree about what a spelling means.
pub fn alter_column(
    name: &str,
    info: &mut ColumnInfo,
    default_value: Option<&Expr>,
    context: &tidb_metabuild::Context,
) -> Refusal<()> {
    // Go clears both marks first, then either re-sets them for the DROP form
    // or lets the staging path decide.
    info.field_type.del_flag(FieldTypeFlags::NO_DEFAULT_VALUE);
    info.default_is_expr = false;
    let Some(expr) = default_value else {
        info.set_default_value(GoAny::nil())
            .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
        info.field_type.add_flags(FieldTypeFlags::NO_DEFAULT_VALUE);
        return Ok(());
    };
    let field_type = info.field_type.clone();
    let staged = stage_column_default(name, &field_type, expr, context)?;
    // Go `updateColumnDefaultValue` turns a staged value that carries no
    // default at all into `ErrInvalidDefaultValue`, which is why
    // `sql_mode=''` plus `SET DEFAULT ''` on TEXT is 1067 here even though
    // the same spelling is accepted when the column is first defined.
    if !staged.has_default() {
        return Err(default_admission_error(
            tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_INVALID_DEFAULT_VALUE
                    .gen_with_stack_by_args(&[name.to_owned().into()]),
            ),
        ));
    }
    persist_column_default(name, info, staged, context)
}

/// A stored default as the check functions read it; `None` for a value that
/// is no string, which no column stores.
fn default_datum(default_value: &GoAny, field_type: &FieldType) -> Option<tidb_datatype::Datum> {
    if default_value.is_nil() {
        return Some(tidb_datatype::Datum::Null);
    }
    let collation = tidb_charset::Collation::from_name(field_type.collation_name())
        .unwrap_or(tidb_charset::Collation::Binary);
    default_value.builtin_string().map(|text| {
        tidb_datatype::Datum::String(tidb_datatype::StringDatum::new(text.as_bytes().to_vec(), collation))
    })
}

/// Go `checkColumnDefaultValue(newReorgExprCtx(), column, defaultValue)`, the
/// owner's check of the default an ALTER COLUMN job carries; `false` when the
/// column keeps no default. The context is ModeNone plus the default statement
/// flags, not the session's SQL mode.
///
/// # Errors
///
/// The refusal of the default.
pub fn check_column_default_value_in_reorg_context(column: &ColumnInfo, default_value: &GoAny) -> Refusal<bool> {
    let Some(value) = default_datum(default_value, &column.field_type) else { return Ok(true) };
    crate::column_defaults::check_column_default_value(
        value,
        &column.field_type,
        column.name.original(),
        &tidb_metabuild::Context::new_non_strict_context(),
        &tidb_datatype::SessionTimeZone::utc(),
    )
    .map(|(has_default_value, _)| has_default_value)
    .map_err(default_admission_error)
}

/// Go `checkDefaultValue(newReorgExprCtx(), column, true)`. That is why `SET
/// DEFAULT '2999-00-00'` is 1067 under STRICT_TRANS_TABLES even though MODIFY
/// COLUMN accepts the same spelling.
///
/// # Errors
///
/// The refusal of the column's default.
pub fn check_default_value_in_reorg_context(column: &ColumnInfo) -> Refusal<()> {
    let default_value = column.get_default_value();
    if !default_value.is_nil() {
        // An expression is not evaluated. A clock marker has no literal to
        // convert: `getColDefaultValue` takes CURRENT_TIMESTAMP and
        // CURRENT_DATE of a time column, which the session's pass admitted.
        let clock = tidb_table::table_from_meta::stored_clock_marker(column).is_some()
            || (column.field_type.code().is_type_time()
                && default_value
                    .builtin_string()
                    .is_some_and(|text| text.as_bytes().eq_ignore_ascii_case(b"CURRENT_DATE")));
        if column.default_is_expr || clock {
            return Ok(());
        }
    }
    let Some(value) = default_datum(&default_value, &column.field_type) else { return Ok(()) };
    crate::column_defaults::check_default_value(
        &value,
        &column.field_type,
        column.name.original(),
        column.version,
        tidb_datatype::DEFAULT_STATEMENT_FLAGS,
        &tidb_datatype::SessionTimeZone::utc(),
        None,
    )
    .map(|_| ())
    .map_err(default_admission_error)
}

/// Go `removeOnUpdateNowFlag`.
fn remove_on_update_now(field_type: &mut FieldType) {
    if field_type.has_flag(FieldTypeFlags::TIMESTAMP) {
        field_type.del_flag(FieldTypeFlags::ON_UPDATE_NOW);
    }
}

/// Go `processDefaultValue`: a `TIMESTAMP`/`YEAR` column with no declared
/// default gets one, then a `NOT NULL` column with no default at all is marked.
fn process_default_value(
    info: &mut ColumnInfo,
    field_type: &mut FieldType,
    has_default_value: bool,
    set_on_update_now: bool,
) {
    if !has_default_value {
        if field_type.has_flag(FieldTypeFlags::TIMESTAMP)
            && field_type.has_flag(FieldTypeFlags::NOT_NULL)
        {
            info.default_value = ColumnDefaultValue::str(if set_on_update_now {
                "0000-00-00 00:00:00"
            } else {
                "CURRENT_TIMESTAMP"
            })
            .into();
        }
        if field_type.code() == FieldTypeCode::Year && field_type.has_flag(FieldTypeFlags::NOT_NULL)
        {
            info.default_value = ColumnDefaultValue::str("0000").into();
        }
        set_no_default_value_flag(field_type, false);
    }
}

/// Go `setNoDefaultValueFlag`.
pub(crate) fn set_no_default_value_flag(field_type: &mut FieldType, has_default_value: bool) {
    if !has_default_value
        && field_type.has_flag(FieldTypeFlags::NOT_NULL)
        && !field_type.has_flag(FieldTypeFlags::AUTO_INCREMENT)
        && !field_type.has_flag(FieldTypeFlags::TIMESTAMP)
    {
        field_type.add_flags(FieldTypeFlags::NO_DEFAULT_VALUE);
    }
}

/// Go `ShouldBuildClusteredIndex`.
pub(crate) fn should_build_clustered_index(
    mode: ClusteredIndexDefMode,
    primary_key_tp: i64,
    single_int_primary_key: bool,
) -> bool {
    match primary_key_tp {
        1 => true,
        0 => match mode {
            ClusteredIndexDefMode::ON => true,
            ClusteredIndexDefMode::INT_ONLY => {
                !tidb_config::config_tree::config::get_global_config().alter_primary_key
                    && single_int_primary_key
            }
            _ => false,
        },
        _ => false,
    }
}

impl From<MysqlError> for DdlAdmissionError {
    fn from(error: MysqlError) -> Self {
        Self::from_mysql_error(error)
    }
}

impl From<ColumnTypeError> for DdlAdmissionError {
    fn from(error: ColumnTypeError) -> Self {
        Self::plain(error.reason)
    }
}

/// The shared [`build_shared_field_type`] reported as this builder's refusal.
fn build_field_type(
    name: &str,
    declared: &ColumnType,
    charset: &str,
    collate: &str,
) -> Refusal<FieldType> {
    Ok(build_shared_field_type(name, declared, charset, collate)?)
}

/// A DEFAULT retained between Go's option-order storage stages and its final
/// `checkDefaultValue` pass.
enum StagedColumnDefault {
    /// A temporal marker is computed at row-write time and therefore has no
    /// settled spelling to cast through the final column type.
    TemporalMarker(String),
    /// Go's computed default whose stored text names a function call or
    /// other expression: `DEFAULT (json_array())` keeps the spelling and
    /// re-runs per omitted row (metadata-only — go stores the same text
    /// with `default_is_expr`).
    Computed(String),
    /// A literal's exact metadata spelling, including fixed-binary padding.
    Settled(crate::column_defaults::SettledColumnDefault),
}

impl StagedColumnDefault {
    fn has_default(&self) -> bool {
        match self {
            Self::TemporalMarker(_) | Self::Computed(_) => true,
            Self::Settled(default) => default.has_default,
        }
    }

    fn has_null_default(&self) -> bool {
        matches!(
            self,
            Self::Settled(default) if default.has_default && default.stored.is_null()
        )
    }
}

fn default_admission_error(error: MysqlError) -> DdlAdmissionError {
    DdlAdmissionError::from_mysql_error(error)
}

/// Go `SetDefaultValue` -> `getDefaultValue` -> `checkColumnDefaultValue`,
/// bounded to the literal and `CURRENT_TIMESTAMP` defaults a `CREATE TABLE`
/// actually writes. Literal defaults are deliberately not persisted here:
/// later column options and table constraints can still change their validity.
///
/// The stored form is Go's own string payload. Most values finish through
/// `Datum.ToString`; binary/bit literals take Go's earlier raw-byte branches,
/// and `CURRENT_TIMESTAMP` stores its marker word.
fn stage_column_default(
    name: &str,
    field_type: &FieldType,
    expr: &Expr,
    context: &tidb_metabuild::Context,
) -> Refusal<StagedColumnDefault> {
    let built = tidb_table::column_default::build_with_current_database(
        expr,
        name,
        field_type,
        context
            .get_expr_ctx()
            .get_eval_ctx()
            .current_database()
            .as_deref(),
        context.get_expr_ctx().get_charset_info().0,
        |expr| {
            // Go `getDefaultValue` evaluates the expression with
            // `expression.EvalSimpleAst`, against no columns, so any column
            // name fails with ErrBadField (1054) 'expression'.
            let resolver = tidb_table::generated_column::TableColumnResolver::with_like_default_escape(
                &[],
                &[],
                context.get_expr_ctx().get_eval_ctx().time_zone(),
                context.get_expr_ctx().get_eval_ctx().like_default_escape(),
            );
            let rewritten = tidb_expr::column_resolver::rewrite_expr_resolved(expr, &resolver).map_err(
                |error| match error {
                    tidb_exprctx::EvalError::UnknownColumnInClause(..) => error.to_mysql_error(),
                    tidb_exprctx::EvalError::Unsupported(message) => MysqlError::unknown(message),
                    _ => MysqlError::unknown("a DEFAULT this node cannot evaluate"),
                },
            )?;
            tidb_expr::eval_expression_once(&rewritten, context.get_expr_ctx().get_eval_ctx())
                .map_err(|_| MysqlError::unknown("a DEFAULT this node cannot evaluate"))
        },
    )
    .map_err(default_admission_error)?;

    match built {
        tidb_table::column_default::ColumnDefault::Computed(computed) => {
            if computed.is_expr() {
                // Go stores the expression spelling with `default_is_expr`
                // and re-runs it per omitted row; the catalog writer carries
                // the same metadata instead of refusing (oracle m3-catalog:
                // CREATE TABLE c13(a json DEFAULT (json_array()))).
                // Go's `DefaultValue` is a Go string: meta JSON writes each
                // byte that is not UTF-8 as U+FFFD.
                return Ok(StagedColumnDefault::Computed(go_json_text(&computed.text)));
            }
            // Go `convertTimestampDefaultValToUTC` parses every other word: a
            // TIMESTAMP takes no CURRENT_DATE.
            if !computed.text.eq_ignore_ascii_case("CURRENT_TIMESTAMP") {
                let eval_ctx = context.get_expr_ctx().get_eval_ctx();
                crate::column_defaults::convert_timestamp_default_val_to_utc(
                    tidb_datatype::Datum::new_string_datum(computed.text.as_str()),
                    field_type,
                    name,
                    eval_ctx.type_ctx_flags(),
                    &eval_ctx.time_zone(),
                )
                .map_err(default_admission_error)?;
            }
            Ok(StagedColumnDefault::TemporalMarker(go_json_text(
                &computed.text,
            )))
        }
        tidb_table::column_default::ColumnDefault::Value(value) => {
            let zone = context.get_expr_ctx().get_eval_ctx().time_zone();
            let settled =
                crate::column_defaults::settle_column_default(value, field_type, name, context, &zone)
                    .map_err(default_admission_error)?;
            Ok(StagedColumnDefault::Settled(settled))
        }
    }
}

/// A Go string as meta JSON writes it: each byte that is not UTF-8 (carried
/// as a `tidb_hack::raw_bytes` escape) becomes U+FFFD.
fn go_json_text(text: &str) -> String {
    let mut text = text.to_owned();
    tidb_table::tables::table_meta::go_json_text_round_trip(&mut text);
    text
}

/// Go `checkDefaultValue` followed by `ColumnInfo.SetDefaultValue`, after the
/// final FieldType has been installed. The setter is load-bearing for BIT:
/// it retains the raw-byte shadow alongside the JSON-facing default value.
fn persist_column_default(
    name: &str,
    info: &mut ColumnInfo,
    staged: StagedColumnDefault,
    context: &tidb_metabuild::Context,
) -> Refusal<()> {
    match staged {
        StagedColumnDefault::TemporalMarker(text) => {
            info.default_is_expr = false;
            info.set_default_value(ColumnDefaultValue::str(&text))
                .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
        }
        StagedColumnDefault::Computed(text) => {
            // Go `checkDefaultValue`: an AUTO_INCREMENT column takes no
            // expression default.
            if info.field_type.has_flag(FieldTypeFlags::AUTO_INCREMENT) {
                return Err(default_admission_error(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_dbterror::ERR_INVALID_DEFAULT_VALUE
                            .gen_with_stack_by_args(&[name.to_owned().into()]),
                    ),
                ));
            }
            // Go stores the expression spelling with `default_is_expr`; the
            // per-row evaluation re-runs it for every omitted column.
            info.default_is_expr = true;
            info.set_default_value(ColumnDefaultValue::str(&text))
                .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
        }
        StagedColumnDefault::Settled(settled) => {
            // Any inline-key NULL default returned at the earlier precheck,
            // so a PRI flag reaching this final Go `checkDefaultValue` arm
            // came from the table-level constraint and is 1171, even when a
            // separate NOT NULL option is also present.
            if settled.has_default
                && settled.stored.is_null()
                && info.field_type.has_flag(FieldTypeFlags::PRI_KEY)
            {
                return Err(default_admission_error(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_dbterror::ERR_PRIMARY_CANT_HAVE_NULL
                            .gen_with_stack_by_args(&[]),
                    ),
                ));
            }
            let zone = context.get_expr_ctx().get_eval_ctx().time_zone();
            crate::column_defaults::check_default_value(
                &settled.stored,
                &info.field_type,
                name,
                info.version,
                context.get_expr_ctx().get_eval_ctx().type_ctx_flags(),
                &zone,
                Some(context),
            )
            .map_err(default_admission_error)?;
            let stored = if settled.stored.is_null() {
                GoAny::nil()
            } else {
                ColumnDefaultValue::string_bytes(settled.stored.sql_bytes().map_err(|_| {
                    DdlAdmissionError::plain(format!(
                        "column `{name}` has an invalid default value"
                    ))
                })?)
                .into()
            };
            info.set_default_value(stored)
                .map_err(|error| DdlAdmissionError::plain(error.to_string()))?;
        }
    }
    Ok(())
}

/// TiDB's shipped DDL mode in UTC, for non-session live compatibility
/// callers.
///
/// Live statement paths must pass their own context through
/// [`build_table_info_from_ast`]. Keeping this constructor explicit makes
/// the legacy live wrappers deterministic without leaking bootstrap's
/// `ModeNone` into user DDL.
pub fn default_ddl_statement_context() -> tidb_sessionctx::StmtContext {
    tidb_sessionctx::StmtContext::for_query()
        .with_strict(true)
        .with_date_modes(tidb_datatype::DateModes::TIDB_DEFAULT_SQL_MODE)
        .with_time_zone(tidb_datatype::SessionTimeZone::utc())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_column_errors_are_reported_at_statement_validation() {
        let ctx = tidb_metabuild::Context::new_non_strict_context();
        for (definitions, code) in [
            ("a int, g int as (missing+1)", 1054),
            ("a int, g int as (other.a+1)", 1103),
            ("g int as (h+1), h int as (1)", 3107),
            ("a int, g int as (missing+1), h int as (rand())", 3102),
            ("a int as (b+1), A int, b int as (a+1)", 1060),
        ] {
            let sql = format!("create table t ({definitions})");
            let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(&sql).unwrap() else {
                panic!("expected DDL");
            };
            let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
                panic!("expected CREATE TABLE");
            };
            let info =
                crate::create_table::build_table_info_with_stmt(&ctx, create, None, "", "utf8mb4", "utf8mb4_bin", None, false)
                    .unwrap();
            for column in info.columns.iter_deref() {
                let column = column.read();
                if column.is_generated() {
                    assert!(column.dependences.is_allocated(), "{sql}");
                }
            }
            let err = build_table_info_from_ast(create, "utf8mb4", "", &ctx, false).unwrap_err();
            assert_eq!(err.code, code, "{sql}");
        }
    }

    #[test]
    fn expression_first_index_part_sets_hidden_column_key_flag() {
        for (keys, flag) in [
            ("((a+1))", FieldTypeFlags::UNIQUE_KEY),
            ("((a+1)), b", FieldTypeFlags::MULTIPLE_KEY),
        ] {
            let sql = format!("create table t (a int, b int, unique key k ({keys}))");
            let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(&sql).unwrap() else {
                panic!("expected DDL");
            };
            let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
                panic!("expected CREATE TABLE");
            };
            let ctx = tidb_metabuild::Context::new_non_strict_context();
            let t = crate::create_table::build_table_info_with_stmt(&ctx, create, None, "", "utf8mb4", "utf8mb4_bin", None, false)
                .unwrap();
            let column = t.columns.get(2).unwrap();
            let column = column.read();
            assert!(column.hidden);
            assert!(column.field_type.has_flag(flag), "{sql}");
        }
    }

    #[test]
    fn duplicate_column_flags_and_index_offset_follow_go() {
        let tidb_ast::Stmt::Ddl(ddl) =
            tidb_parser::parse("create table t (aa int, Aa bigint, key k (AA))").unwrap()
        else {
            panic!("expected DDL");
        };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
            panic!("expected CREATE TABLE");
        };
        let context = tidb_metabuild::Context::new_non_strict_context();
        let t =
            crate::create_table::build_table_info_with_stmt(&context, create, None, "", "utf8mb4", "utf8mb4_bin", None, false).unwrap();
        let flags: Vec<_> = t
            .columns
            .iter_deref()
            .map(|col| col.read().field_type.has_flag(FieldTypeFlags::MULTIPLE_KEY))
            .collect();
        assert_eq!(flags, [false, true]);
        let key = t.indices.get(0).unwrap().read().columns.get(0).unwrap();
        assert_eq!(key.read().offset, 0);
        assert_eq!(key.read().name.original(), "aa");
    }

    /// Go `TestAddVectorIndexSimple`'s `VectorInfo.Kind` (Go e26d86f9fb5):
    /// a vector index persists its kind, HNSW.
    #[test]
    fn vector_index_records_its_hnsw_kind() {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(
            "create table t (a int, c vector(3), vector index v((vec_cosine_distance(c))) using hnsw)",
        )
        .unwrap() else {
            panic!("expected DDL");
        };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
            panic!("expected CREATE TABLE");
        };
        let context = tidb_metabuild::Context::new_non_strict_context();
        let built =
            crate::create_table::build_table_info_with_stmt(&context, create, None, "", "utf8mb4", "utf8mb4_bin", None, false).unwrap();
        let index = built.indices.get(0).unwrap();
        let vector = index.read().vector_info.clone().expect("a vector index");
        let vector = vector.read();
        assert_eq!(vector.kind, tidb_model::index::VECTOR_INDEX_KIND_HNSW);
        assert_eq!(vector.dimension, 3);
        assert_eq!(vector.distance_metric, tidb_model::index::distance_metric::COSINE);
        let json = serde_json::to_string(&*vector).unwrap();
        assert!(json.starts_with(r#"{"kind":"HNSW","dimension":3"#), "{json}");
    }

    #[test]
    fn duplicate_column_is_reported_by_table_validation() {
        let tidb_ast::Stmt::Ddl(ddl) =
            tidb_parser::parse("create table orders (aa int, b int, Aa int)").unwrap()
        else {
            panic!("expected DDL");
        };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else {
            panic!("expected CREATE TABLE");
        };
        let context = tidb_metabuild::Context::new_non_strict_context();
        let built =
            crate::create_table::build_table_info_with_stmt(&context, create, None, "", "utf8mb4", "utf8mb4_bin", None, false)
                .unwrap();
        let names: Vec<_> = built
            .columns
            .iter_deref()
            .map(|column| column.read().name.original().to_owned())
            .collect();
        assert_eq!(names, ["aa", "b", "Aa"]);
        let error = build_table_info_from_ast(create, "utf8mb4", "utf8mb4_bin", &context, false)
            .unwrap_err();
        assert_eq!(error.code, 1060);
        assert_eq!(error.reason, "Duplicate column name 'Aa'");
    }
}

/// Go `index_full_text_test.go`.
#[cfg(test)]
mod full_text_tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_model::index::full_text_parser_type;

    fn column(id: i64, name: &str, field_type: FieldType) -> tidb_model::ColumnInfo {
        tidb_model::ColumnInfo {
            id,
            name: tidb_ast::CiString::new(name),
            field_type,
            ..Default::default()
        }
    }

    fn text() -> FieldType {
        FieldType::new(FieldTypeCode::Blob).with_collation_name("utf8mb4_bin")
    }

    /// Go `TestBuildFullTextInfoColumnTypeCompatibility`, through
    /// `checkFullTextParserColumnType`.
    #[test]
    fn test_full_text_parser_column_type_compatibility() {
        let check = |field_type: FieldType, parser: &str| {
            crate::index::check_full_text_parser_column_type(&column(1, "value", field_type), parser)
                .map_err(|error| error.message)
        };
        let mut enum_type = FieldType::new(FieldTypeCode::Enum);
        enum_type.set_elems(vec!["small".into(), "medium".into(), "large".into()]);
        for code in [
            FieldTypeCode::Tiny,
            FieldTypeCode::Short,
            FieldTypeCode::Int24,
            FieldTypeCode::Long,
            FieldTypeCode::LongLong,
            FieldTypeCode::Bit,
            FieldTypeCode::Year,
            FieldTypeCode::Float,
            FieldTypeCode::Double,
            FieldTypeCode::Date,
            FieldTypeCode::NewDate,
            FieldTypeCode::Datetime,
            FieldTypeCode::Timestamp,
            FieldTypeCode::Duration,
            FieldTypeCode::Varchar,
        ] {
            check(FieldType::new(code), full_text_parser_type::EXACT_VALUE_V1).unwrap();
        }
        check(enum_type.clone(), full_text_parser_type::EXACT_VALUE_V1).unwrap();
        check(text(), full_text_parser_type::EXACT_VALUE_V1).unwrap();
        // Text analyzers accept character strings.
        for parser in [
            full_text_parser_type::STANDARD_V1,
            full_text_parser_type::MULTILINGUAL_V1,
            full_text_parser_type::NGRAM_V1,
            full_text_parser_type::PATH_HIERARCHY_V1,
        ] {
            check(text(), parser).unwrap();
            for field_type in [FieldType::new(FieldTypeCode::LongLong), enum_type.clone()] {
                assert!(!crate::index::is_full_text_string_column_type(&field_type));
                let error = check(field_type, parser).unwrap_err();
                assert!(error.contains("can only be used on a"), "{error}");
            }
        }
        // STANDARD and MULTILINGUAL predate column-level parser definitions
        // and accept binary strings; the newer parsers do not.
        let binary_varchar = || FieldType::new(FieldTypeCode::Varchar).with_collation_name("binary");
        for parser in [full_text_parser_type::STANDARD_V1, full_text_parser_type::MULTILINGUAL_V1] {
            check(FieldType::new(FieldTypeCode::Blob), parser).unwrap();
            check(binary_varchar(), parser).unwrap();
        }
        for parser in [full_text_parser_type::NGRAM_V1, full_text_parser_type::PATH_HIERARCHY_V1] {
            for field_type in [FieldType::new(FieldTypeCode::Blob), binary_varchar()] {
                let error = check(field_type, parser).unwrap_err();
                assert!(error.contains("non-binary string-like column"), "{error}");
            }
        }
        for field_type in [
            FieldType::new(FieldTypeCode::NewDecimal),
            FieldType::new(FieldTypeCode::Json),
            FieldType::new(FieldTypeCode::Set),
            FieldType::new(FieldTypeCode::Geometry),
            FieldType::new(FieldTypeCode::VectorFloat32),
            binary_varchar(),
            FieldType::new(FieldTypeCode::Blob),
        ] {
            let error = check(field_type, full_text_parser_type::EXACT_VALUE_V1).unwrap_err();
            assert!(error.contains("fulltext parser EXACT does not support column value"), "{error}");
        }
    }

    /// Go `buildFullTextIndexFieldOption` of a parameterless parser: NGRAM
    /// and PATH_HIERARCHY store their defaults.
    #[test]
    fn test_build_full_text_index_field_option_defaults() {
        let ngram = crate::index::build_full_text_index_field_option(&spec("NGRAM")).unwrap();
        assert!(ngram.enable_bm25);
        let options = ngram.ngram.unwrap();
        assert_eq!((options.min_gram, options.max_gram, options.lower_case), (3, 3, true));
        assert_eq!(options.granularity, "WORD");
        let path =
            crate::index::build_full_text_index_field_option(&spec("PATH_HIERARCHY")).unwrap();
        assert_eq!(path.path_hierarchy.unwrap().delimiter, "/");
        let standard = crate::index::build_full_text_index_field_option(&spec("STANDARD")).unwrap();
        assert!(standard.ngram.is_none() && standard.path_hierarchy.is_none());
        let error = crate::index::build_full_text_index_field_option(&spec("nosuch")).unwrap_err();
        assert_eq!(error.message, "Unsupported add columnar index: fulltext index must specify a valid parser");
    }

    fn spec(name: &str) -> tidb_ast::FullTextParserSpec {
        tidb_ast::FullTextParserSpec::by_sql_name(name)
    }

    fn key_part(name: &str) -> IndexPart {
        with_parsers(name, Vec::new())
    }

    fn with_parsers(name: &str, parsers: Vec<tidb_ast::FullTextParserSpec>) -> IndexPart {
        IndexPart::Column {
            qualifier: Default::default(),
            name: name.to_owned(),
            prefix_len: None,
            desc: false,
            parsers,
        }
    }

    /// Go `TestBuildFullTextInfoLegacySharedParser` and
    /// `TestBuildFullTextInfoAllowsOverlappingIndexes` with the index-level
    /// parser.
    #[test]
    fn test_build_full_text_info_shared_parser() {
        let mut table = TableInfo {
            name: tidb_ast::CiString::new("t"),
            ..Default::default()
        };
        table.columns = tidb_model::go_runtime::GoSharedPointerSlice::from(vec![
            column(1, "col1", FieldType::new(FieldTypeCode::Varchar)),
            column(2, "col2", text()),
        ]);
        let parts = [key_part("col1"), key_part("col2")];

        let info = build_full_text_info_with_check(&parts, None, &table).unwrap();
        assert_eq!(info.parser_type, full_text_parser_type::STANDARD_V1);
        let fields = info.index_fields.unwrap();
        assert_eq!(fields.iter().map(|field| field.column_id).collect::<Vec<_>>(), [1, 2]);
        assert!(fields
            .iter()
            .all(|field| field.index_field_option.analyzer_type == full_text_parser_type::STANDARD_V1));

        let info = build_full_text_info_with_check(&parts[..1], Some(&spec("MULTILINGUAL")), &table).unwrap();
        assert_eq!(info.parser_type, full_text_parser_type::MULTILINGUAL_V1);
        let fields = info.index_fields.unwrap();
        assert_eq!(fields[0].index_field_option.analyzer_type, full_text_parser_type::MULTILINGUAL_V1);
        assert!(fields[0].index_field_option.ngram.is_none());

        let info = build_full_text_info_with_check(&parts, Some(&spec("ngram")), &table).unwrap();
        assert_eq!(info.index_fields.unwrap()[1].index_field_option.ngram.as_ref().unwrap().min_gram, 3);
        // Each column is checked against the shared parser.
        let mut binary_table = table.clone();
        binary_table.columns = tidb_model::go_runtime::GoSharedPointerSlice::from(vec![column(
            1,
            "col1",
            FieldType::new(FieldTypeCode::Blob),
        )]);
        build_full_text_info_with_check(&parts[..1], Some(&spec("STANDARD")), &binary_table).unwrap();
        let error = build_full_text_info_with_check(&parts[..1], Some(&spec("NGRAM")), &binary_table).unwrap_err().reason;
        assert!(error.contains("non-binary string-like column"), "{error}");

        let refusal = |parts: &[IndexPart], parser: &str| {
            let parser = (!parser.is_empty()).then(|| spec(parser));
            build_full_text_info_with_check(parts, parser.as_ref(), &table).unwrap_err().reason
        };
        assert!(refusal(&[key_part("col1"), key_part("COL1")], "").contains("duplicate fulltext index column COL1"));
        assert!(refusal(&[], "").contains("fulltext index must specify at least one column"));
        assert!(refusal(&[key_part("col1")], "bogus").contains("fulltext index must specify a valid parser"));
        let ordered = |prefix_len, desc| IndexPart::Column {
            qualifier: Default::default(),
            name: "col1".to_owned(),
            prefix_len,
            desc,
            parsers: Vec::new(),
        };
        assert!(refusal(&[ordered(Some(3), false)], "").contains("fulltext index does not support prefix length"));
        assert!(refusal(&[ordered(None, true)], "").contains("fulltext index does not support DESC order"));
    }

    fn two_columns() -> TableInfo {
        TableInfo {
            name: tidb_ast::CiString::new("t"),
            columns: tidb_model::go_runtime::GoSharedPointerSlice::from(vec![
                column(20, "col1", FieldType::new(FieldTypeCode::Varchar)),
                column(10, "col2", text()),
            ]),
            ..Default::default()
        }
    }

    /// Go `TestBuildFullTextInfoWithPerColumnParsers`.
    #[test]
    fn test_build_full_text_info_with_per_column_parsers() {
        let ngram = tidb_ast::FullTextParserSpec {
            ngram: Some(tidb_ast::FullTextNgramParserParams {
                min_gram: Some(2),
                max_gram: Some(4),
                ..Default::default()
            }),
            ..spec("NGRAM")
        };
        let path = tidb_ast::FullTextParserSpec {
            path_hierarchy: Some(tidb_ast::FullTextPathHierarchyParserParams {
                delimiter: Some("/".to_owned()),
            }),
            ..spec("PATH_HIERARCHY")
        };
        let parts = [
            with_parsers("col1", vec![spec("MULTILINGUAL"), ngram]),
            with_parsers("col2", vec![spec("EXACT"), path]),
        ];
        let info = build_full_text_info_with_check(&parts, None, &two_columns()).unwrap();
        assert_eq!(info.parser_type, "");
        let fields = info.index_fields.unwrap();
        assert_eq!(
            fields
                .iter()
                .map(|field| (field.column_id, field.index_field_option.analyzer_type.as_str()))
                .collect::<Vec<_>>(),
            [
                (20, full_text_parser_type::MULTILINGUAL_V1),
                (20, full_text_parser_type::NGRAM_V1),
                (10, full_text_parser_type::EXACT_VALUE_V1),
                (10, full_text_parser_type::PATH_HIERARCHY_V1),
            ]
        );
        let ngram = fields[1].index_field_option.ngram.as_ref().unwrap();
        assert_eq!((ngram.min_gram, ngram.max_gram), (2, 4));
        assert_eq!(fields[3].index_field_option.path_hierarchy.as_ref().unwrap().delimiter, "/");
    }

    /// Go `TestBuildFullTextInfoRejectsInvalidParserAssignments`.
    #[test]
    fn test_build_full_text_info_rejects_invalid_parser_assignments() {
        let exact_with_ngram = tidb_ast::FullTextParserSpec {
            ngram: Some(Default::default()),
            ..spec("EXACT")
        };
        for (parts, shared, message) in [
            (
                vec![with_parsers("col1", vec![spec("EXACT")])],
                Some(spec("STANDARD")),
                "cannot mix index-level and column-level parser definitions",
            ),
            (
                vec![with_parsers("col1", vec![spec("EXACT")]), key_part("col2")],
                None,
                "every fulltext index column must specify at least one parser",
            ),
            (
                vec![key_part("col1"), key_part("col1")],
                None,
                "duplicate fulltext index column col1",
            ),
            (
                vec![with_parsers("col1", vec![spec("EXACT"), spec("EXACT")])],
                None,
                "duplicate fulltext parser EXACT for column col1",
            ),
            (
                vec![with_parsers("col1", vec![exact_with_ngram])],
                None,
                "fulltext parser EXACT does not support parameters",
            ),
        ] {
            let error = build_full_text_info_with_check(&parts, shared.as_ref(), &two_columns()).unwrap_err().reason;
            assert!(error.contains(message), "{error}");
        }
    }

    /// Go `TestBuildFullTextParserOptions`.
    #[test]
    fn test_build_full_text_parser_options() {
        let ngram = |params: tidb_ast::FullTextNgramParserParams| {
            crate::index::build_full_text_index_field_option(&tidb_ast::FullTextParserSpec {
                ngram: Some(params),
                ..spec("NGRAM")
            })
            .map(|option| option.ngram.unwrap())
        };
        let option = ngram(tidb_ast::FullTextNgramParserParams {
            min_gram: Some(3),
            max_gram: Some(5),
            granularity: Some("char".to_owned()),
            lower_case: Some(false),
        })
        .unwrap();
        assert_eq!((option.min_gram, option.max_gram, option.lower_case), (3, 5, false));
        assert_eq!(option.granularity, "CHAR");
        let error = ngram(tidb_ast::FullTextNgramParserParams {
            max_gram: Some(6),
            ..Default::default()
        })
        .unwrap_err();
        assert!(error.message.contains("MAX_GRAM must be less than or equal to 5"), "{}", error.message);

        let path = crate::index::build_full_text_index_field_option(&tidb_ast::FullTextParserSpec {
            path_hierarchy: Some(tidb_ast::FullTextPathHierarchyParserParams {
                delimiter: Some(".".to_owned()),
            }),
            ..spec("PATH_HIERARCHY")
        })
        .unwrap();
        assert_eq!(path.path_hierarchy.unwrap().delimiter, ".");
    }

    #[test]
    fn should_build_clustered_index_respects_alter_primary_key() {
        let previous = tidb_config::config_tree::config::get_global_config();
        let mut enabled = (*previous).clone();
        enabled.alter_primary_key = true;
        tidb_config::config_tree::config::store_global_config(enabled);
        assert!(!should_build_clustered_index(
            ClusteredIndexDefMode::INT_ONLY,
            0,
            true,
        ));
        assert!(should_build_clustered_index(
            ClusteredIndexDefMode::INT_ONLY,
            tidb_ast::PrimaryKeyStorage::Clustered.tp(),
            true,
        ));
        let mut disabled = (*previous).clone();
        disabled.alter_primary_key = false;
        tidb_config::config_tree::config::store_global_config(disabled);
        assert!(should_build_clustered_index(
            ClusteredIndexDefMode::INT_ONLY,
            0,
            true,
        ));
        tidb_config::config_tree::config::store_global_config((*previous).clone());
    }

    fn ci(name: &str) -> CiString {
        CiString::from(name)
    }

    fn like(source: &TableInfo) -> TableInfo {
        build_table_info_with_like("other", "base", source, tidb_ast::CreateTableTemporary::None, false).unwrap()
    }

    fn definition(id: i64, less_than: &[&str], in_values: Option<&[&str]>) -> tidb_model::PartitionDefinition {
        let mut definition = tidb_model::PartitionDefinition { id, name: ci("p0"), ..Default::default() };
        definition.less_than = GoSharedSlice::from_vec(less_than.iter().map(|value| (*value).to_owned()).collect());
        if let Some(values) = in_values {
            definition.in_values = GoSharedSlice::from_vec(
                values.iter().map(|value| GoSharedSlice::from_vec(vec![(*value).to_owned()])).collect(),
            );
        }
        definition
    }

    /// Go `TestBuildTableInfoWithLikeIsolation`'s "constraints filtered and
    /// cloned without mutating source".
    #[test]
    fn a_copy_has_its_own_public_constraints() {
        let constraint = |id, name: &str, column: &str, enforced, state| tidb_model::table::ConstraintInfo {
            id,
            name: ci(name),
            table: ci("base"),
            constraint_cols: vec![ci(column)].into(),
            enforced,
            expr_string: format!("{column} > 0"),
            state,
            ..Default::default()
        };
        let source = TableInfo {
            name: ci("base"),
            constraints: tidb_model::GoSharedPointerSlice::from_nullable(vec![
                Some(constraint(2, "base_chk_2", "b", true, SchemaState::PUBLIC)),
                Some(constraint(3, "base_chk_1", "a", false, SchemaState::PUBLIC)),
                Some(constraint(4, "pending_chk", "c", true, SchemaState::WRITE_ONLY)),
            ]),
            lock: Some(tidb_model::GoShared::new(tidb_model::table::TableLockInfo::default())),
            exchange_partition_info: Some(tidb_model::GoShared::new(tidb_model::table::ExchangePartitionInfo {
                exchange_partition_table_id: 100,
                exchange_partition_def_id: 200,
                ..Default::default()
            })),
            ..Default::default()
        };
        let summary = |info: &TableInfo| -> Vec<(String, String, bool)> {
            info.constraints
                .iter_deref()
                .map(|constraint| {
                    let constraint = constraint.read();
                    (constraint.name.original().to_owned(), constraint.expr_string.clone(), constraint.enforced)
                })
                .collect()
        };
        let row = |name: &str, expr: &str, enforced| (name.to_owned(), expr.to_owned(), enforced);
        let before = summary(&source);
        let copy = like(&source);
        assert_eq!(summary(&copy), [row("base_chk_1", "b > 0", true), row("base_chk_2", "a > 0", false)]);
        assert!(copy.lock.is_none() && copy.exchange_partition_info.is_none());
        assert_eq!(summary(&source), before);
        assert!(source.lock.is_some() && source.exchange_partition_info.is_some());
    }

    /// Its "list partition validation does not mutate source InValues" and
    /// "range partition preserves nil InValues".
    #[test]
    fn a_copy_has_its_own_partition_values() {
        let partitioned = |partition_type, definition| TableInfo {
            name: ci("source"),
            partition: Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
                partition_type,
                enable: true,
                definitions: GoSharedSlice::from_vec(vec![definition]),
                ..Default::default()
            })),
            ..Default::default()
        };
        let first = |info: &TableInfo| info.partition.as_ref().unwrap().read().definitions.get(0);
        let source = partitioned(tidb_ast::PartitionType::LIST, definition(1, &[], Some(&["1 + 1", "3"])));
        let copy = like(&source);
        first(&copy).in_values.set(0, GoSharedSlice::from_vec(vec!["2".to_owned()]));
        assert_eq!(first(&source).in_values.get(0).snapshot(), ["1 + 1"]);

        let source = partitioned(tidb_ast::PartitionType::RANGE, definition(1, &["10"], None));
        let copy = like(&source);
        assert!(!first(&copy).in_values.is_allocated());
        first(&copy).less_than.set(0, "20".to_owned());
        assert_eq!(first(&source).less_than.snapshot(), ["10"]);
    }

    /// Its "in-flight partition DDL state cleared without mutating source".
    #[test]
    fn a_copy_has_no_running_partition_ddl() {
        let running = tidb_model::PartitionInfo {
            partition_type: tidb_ast::PartitionType::RANGE,
            expr: "`id`".to_owned(),
            enable: true,
            num: 2,
            definitions: GoSharedSlice::from_vec(vec![definition(1, &["10"], None)]),
            adding_definitions: GoSharedSlice::from_vec(vec![definition(2, &["20"], None)]),
            dropping_definitions: GoSharedSlice::from_vec(vec![definition(3, &["30"], None)]),
            new_partition_ids: GoSharedSlice::from_vec(vec![4]),
            original_partition_ids_order: GoSharedSlice::from_vec(vec![1, 3]),
            states: GoSharedSlice::from_vec(vec![tidb_model::PartitionState { id: 2, state: SchemaState::WRITE_ONLY }]),
            ddl_action: tidb_model::ActionType::ACTION_EXCHANGE_TABLE_PARTITION,
            ddl_state: SchemaState::WRITE_ONLY,
            new_table_id: 99,
            ddl_type: tidb_ast::PartitionType::HASH,
            ddl_expr: "`id`".to_owned(),
            ddl_columns: GoSharedSlice::from_vec(vec![ci("id")]),
            ..Default::default()
        };
        let json = |info: &tidb_model::PartitionInfo| serde_json::to_value(info).unwrap();
        let mut idle = running.clone_like_go();
        idle.definitions = GoSharedSlice::from_vec(vec![definition(1, &["10"], None)]);
        idle.adding_definitions = Default::default();
        idle.dropping_definitions = Default::default();
        idle.new_partition_ids = Default::default();
        idle.original_partition_ids_order = Default::default();
        idle.states = Default::default();
        idle.ddl_action = Default::default();
        idle.ddl_state = SchemaState::NONE;
        idle.new_table_id = 0;
        idle.ddl_type = Default::default();
        idle.ddl_expr = String::new();
        idle.ddl_columns = Default::default();

        let before = json(&running);
        let source = TableInfo {
            name: ci("source"),
            partition: Some(tidb_model::GoShared::new(running)),
            ..Default::default()
        };
        assert_eq!(json(&like(&source).partition.unwrap().read()), json(&idle));
        assert_eq!(json(&source.partition.unwrap().read()), before);
    }
}
