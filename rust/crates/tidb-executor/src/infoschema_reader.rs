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

//! The `information_schema` virtual tables.
//!
//! Go builds these in `pkg/infoschema/tables.go` as memory tables whose rows
//! are computed from the schema state at query time; this does the same over
//! the catalog. Clients introspect through these rather than through `SHOW`,
//! so the column lists must match exactly -- a `SELECT *` that returns the
//! wrong arity breaks a client that reads by position.
//!
//! Column definitions live in `tidb_infoschema::infoschema_meta`. SessionExtendedInfoSchema-backed
//! readers below share the statement's schema and privilege snapshot. Session
//! dispatch composes process-owned providers for runtime tables. A declared
//! virtual table does not imply that its live provider is implemented; remaining
//! provider gaps are tracked in the structural parity register.

use std::sync::Arc;
use std::borrow::Cow;
use std::collections::HashMap;

use tidb_ast::CiString;
use tidb_datatype::{
    Datum, FieldType, FieldTypeCode, strict_integer_display_width, UNSPECIFIED_LENGTH,
};
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_model::{ColumnInfo, GoShared, SchemaState, TableInfo};
use tidb_planner::memtable_infoschema_extractor::{InfoSchemaBaseExtractor, SchemaAndTable};
use tidb_planner::memtable_predicate_extractor::MemTableExtractor;
use tidb_privilege::PrivilegeTypeExt;
use tidb_stats_handle::catalog_statistics::CatalogStatistics;
use tidb_stats_handle::stmt_ctx::StatsStmtCtx;
use tidb_stats_handle::table_size_stats::CatalogTableStatistics;
use tidb_stats_handle_storage::table_size_stats::{
    estimate_data_length, get_data_and_index_length, TableRowStatsSnapshot, TableSizeSource, TableStorageStatsProvider,
};
use crate::{DriverError, SessionExtendedInfoSchema, TableEntry};

use tidb_infoschema::infoschema_meta::INFORMATION_SCHEMA;

/// Go's catalog name, which is always `def`.
const CATALOG: &str = "def";
/// Go `mysql.DefaultCharset` / its default collation, reported for every
/// schema and character column.
const CHARSET: &str = "utf8mb4";
const COLLATION: &str = "utf8mb4_bin";
/// Go's fixed per-column privilege list.
const PRIVILEGES: &str = "select,insert,update,references";

/// A string cell.
fn text(value: &str) -> Datum {
    Datum::Bytes(value.as_bytes().to_vec())
}

/// Go's `mysql.AllPrivMask`, the mask almost every `information_schema`
/// retriever tests a row against ("does this account hold ANY privilege on
/// this object").
const ANY_PRIV: PrivMask = PrivMask::Any;

/// The per-row privilege filter Go's `information_schema` retrievers apply,
/// as an owned snapshot of the asking session -- the catalog is borrowed
/// under a lock while these rows are built, so the decision cannot call back
/// into the session.
///
/// A `SchemaVisibility::unrestricted()` shows everything, which is Go's own
/// `checker == nil` arm (`infoschema_reader.go`'s `hasPriv` explains it: a
/// missing privilege manager is the signature of an internal statement).
#[derive(Clone, Default)]
pub struct SchemaVisibility {
    account: Option<Arc<tidb_privilege::StatementAccount>>,
}

/// Which of Go's two masks a retriever filters with.
#[derive(Clone, Copy)]
pub enum PrivMask {
    /// `mysql.AllPrivMask`.
    Any,
    /// `mysql.AllColumnPrivs`, which only `COLUMNS` uses.
    Column,
    /// `mysql.SelectPriv`, which `PARTITIONS` asks for.
    Select,
    /// `mysql.AllTablePrivMask`, which the constraint tables ask for.
    Table,
}

impl SchemaVisibility {
    /// Every object visible -- Go's `checker == nil`.
    #[must_use]
    pub fn unrestricted() -> Self {
        Self::default()
    }

    /// The filter for the account a statement runs as; a session without one
    /// sees everything.
    #[must_use]
    pub fn for_session(account: Option<Arc<tidb_privilege::StatementAccount>>) -> Self {
        Self { account }
    }

    /// Whether SEM hides the cluster's addresses from the session: it is on,
    /// and the session has no privilege checker or lacks
    /// `RESTRICTED_TABLES_ADMIN`.
    pub(crate) fn sem_hides_addresses(&self) -> bool {
        tidb_sem_compat::is_enabled()
            && !self.account.as_ref().is_some_and(|account| {
                account.privileges().request_dynamic_verification(&account.roles, "RESTRICTED_TABLES_ADMIN", false)
            })
    }

    /// Go `RequestVerification(activeRoles, database, table, "", mask)`.
    #[must_use]
    pub fn allows(&self, database: &str, table: &str, mask: PrivMask) -> bool {
        self.allows_bits(
            database,
            table,
            match mask {
                PrivMask::Any => tidb_privilege::all_priv_mask(),
                PrivMask::Column => tidb_privilege::all_column_privs_mask(),
                PrivMask::Select => tidb_mysql::SelectPriv.bit(),
                PrivMask::Table => tidb_mysql::AllTablePrivMask.bit(),
            },
        )
    }

    /// Go `dataForColumnsInTable`'s `priv`: each of `mysql.AllColumnPrivs`
    /// the session holds on the table, joined lower-case as `PrivToString`
    /// prints them. A session with no privilege checker sees all four.
    fn column_privileges(&self, database: &str, table: &str) -> String {
        if self.account.is_none() {
            return PRIVILEGES.to_owned();
        }
        [
            (tidb_mysql::SelectPriv, "select"),
            (tidb_mysql::InsertPriv, "insert"),
            (tidb_mysql::UpdatePriv, "update"),
            (tidb_mysql::ReferencesPriv, "references"),
        ]
        .iter()
        .filter(|(privilege, _)| self.allows_bits(database, table, privilege.bit()))
        .map(|(_, name)| *name)
        .collect::<Vec<_>>()
        .join(",")
    }

    fn allows_bits(&self, database: &str, table: &str, mask: u64) -> bool {
        self.account.as_ref().is_none_or(|account| {
            account.privileges().request_verification(
                &account.roles,
                database,
                table,
                "",
                tidb_mysql::PrivilegeType(mask),
            )
        })
    }
}

/// Go `ListSchemasAndTables` with each reader's
/// `RequestVerification(schema, table, "", mask)`: the tables `ex` selects
/// that the asking session may see.
///
/// Every reader of the catalog's tables lists them here, so a new one cannot
/// be written that forgets the check.
fn list_visible_tables(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    mask: PrivMask,
) -> Result<Vec<SchemaAndTable>, DriverError> {
    let mut listed = ex.list_schemas_and_tables(catalog).map_err(|error| error.to_mysql_error())?;
    listed.retain(|(schema, table)| visibility.allows(schema.lowercase(), table.read().name.lowercase(), mask));
    Ok(listed)
}

/// The readers' `nameToCol`: the columns of `table` by lower-case name.
fn name_to_col(table: &TableInfo) -> HashMap<String, GoShared<ColumnInfo>> {
    table.columns.iter_deref().map(|column| (column.read().name.lowercase().to_owned(), column.clone())).collect()
}

/// An index key part's name and expression cells: an expression part is a
/// hidden column, `NULL` beside its expression.
fn key_part_cells(column: &ColumnInfo) -> (Datum, Datum) {
    if column.hidden {
        (text("NULL"), text(&column.generated_expr_string))
    } else {
        (text(column.name.original()), Datum::Null)
    }
}

/// `SUB_PART`: the length of a prefix key part.
fn sub_part(length: i64) -> Datum {
    if length == UNSPECIFIED_LENGTH {
        Datum::Null
    } else {
        Datum::Int(length)
    }
}

/// Go `memtableRetriever.setDataFromIndexUsage`: one row for every index the
/// predicates select of every table visible to the current account, joined
/// with the Domain's node-global usage counters. Integer primary-key handles
/// use synthetic index ID zero because Go does not keep them in
/// `TableInfo.Indices`.
///
/// # Errors
/// The store's, reading the tables' metadata.
pub fn set_data_from_index_usage(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    collector: &tidb_stats_handle_usage_indexusage::Collector,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let never_used = tidb_stats_handle_usage_indexusage::Sample::default().last_used_at;
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        let table = table.read();
        for (name, id) in ex.list_indexes(&table) {
            let usage = collector.get_index_usage(table.id, id);
            // Go prints the lower-case name, but `PRIMARY` for the primary key.
            let name = if name == "primary" { "PRIMARY" } else { &name };
            let mut row = vec![
                text(schema.original()),
                text(table.name.original()),
                text(name),
                Datum::Int(usage.query_total as i64),
                Datum::Int(usage.kv_req_total as i64),
                Datum::Int(usage.row_access_total as i64),
            ];
            row.extend(usage.percentage_access.into_iter().map(|value| Datum::Int(value as i64)));
            row.push(if usage.last_used_at == never_used {
                Datum::Null
            } else {
                let core = tidb_datatype::from_go_time(usage.last_used_at.with_timezone(&chrono::Local));
                Datum::new_time(
                    tidb_datatype::Time::new(core, tidb_datatype::TimeType::Timestamp, 0)
                        .expect("fsp 0 is valid for TIDB_INDEX_USAGE timestamps"),
                )
            });
            rows.push(row);
        }
    }
    Ok(rows)
}

/// The tables [`table_rows`] answers, which a scan retrieves itself.
pub const SERVED_TABLES: &[&str] = &[
    "SCHEMATA",
    "SCHEMATA_EXTENSIONS",
    "TABLES",
    "PARTITIONS",
    "VIEWS",
    "COLUMNS",
    "KEY_COLUMN_USAGE",
    "STATISTICS",
    "TABLE_CONSTRAINTS",
    "CHECK_CONSTRAINTS",
    "TIDB_CHECK_CONSTRAINTS",
    "KEYWORDS",
    "TIFLASH_REPLICA",
    "REFERENTIAL_CONSTRAINTS",
    "CHARACTER_SETS",
    "ENGINES",
    "TRIGGERS",
    "ROUTINES",
    "EVENTS",
    "TIDB_INDEXES",
    "METRICS_TABLES",
    "PARAMETERS",
    "PLUGINS",
    "SEQUENCES",
    "RESOURCE_GROUPS",
    "COLLATIONS",
    "COLLATION_CHARACTER_SET_APPLICABILITY",
    "SCHEMA_PRIVILEGES",
    "TABLE_PRIVILEGES",
    "COLUMN_PRIVILEGES",
    "TIDB_MVIEWS",
    "TIDB_MLOGS",
    "TIDB_TABLE_MVIEW_DEPENDENCIES",
];

/// Whether [`table_rows`] answers `name`.
#[must_use]
pub fn serves_table(name: &str) -> bool {
    SERVED_TABLES.iter().any(|table| name.go_lower_eq(table))
}

/// Go `e.extractor.(*plannercore.InfoSchema…Extractor)`: the scan's
/// extractor, or the one of `table` that names nothing for a reader without a
/// plan.
///
/// # Errors
/// `table` lists no schema objects.
pub(crate) fn info_schema_extractor<'a>(
    extractor: Option<&'a MemTableExtractor>,
    table: &str,
) -> Result<Cow<'a, InfoSchemaBaseExtractor>, DriverError> {
    if let Some(MemTableExtractor::InfoSchema(ex)) = extractor {
        return Ok(Cow::Borrowed(ex));
    }
    match MemTableExtractor::for_table(INFORMATION_SCHEMA, table) {
        Some(MemTableExtractor::InfoSchema(ex)) => Ok(Cow::Owned(*ex)),
        _ => Err(DriverError::unsupported(format!("wrong extractor type of {table}"))),
    }
}

/// The rows of the `information_schema` table `read` scans, computed from
/// `catalog` and filtered by what `visibility` may see; `None` for a table
/// this module does not answer.
///
/// # Errors
/// The store's, reading the tables' metadata, and `TIFLASH_REPLICA`'s, when
/// the stores cannot be read.
pub fn table_rows(
    read: &crate::mem_table_retrieval::MemTableRead,
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    table_storage_stats: Option<&dyn TableStorageStatsProvider>,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Vec<Datum>>>, DriverError> {
    let name = read.table_name.as_str();
    if matches!(&read.extractor, Some(MemTableExtractor::InfoSchema(ex)) if ex.skip_request) {
        return Ok(Some(Vec::new()));
    }
    let ex = || info_schema_extractor(read.extractor.as_ref(), name);
    let sizes = TableSizeReader {
        stats_handle: ctx.stats_handle(),
        provider: table_storage_stats,
        need_col_length: read.table_size_stats_need_col_length(),
    };
    if name.go_lower_eq("SCHEMATA") {
        return Ok(Some(set_data_from_schemata(catalog, visibility, &*ex()?)));
    }
    if name.go_lower_eq("SCHEMATA_EXTENSIONS") {
        return Ok(Some(set_data_from_schemata_extensions(catalog, visibility, &*ex()?)));
    }
    if name.go_lower_eq("TABLES") {
        return set_data_from_tables(catalog, visibility, &*ex()?, &read.columns, &sizes, ctx).map(Some);
    }
    if name.go_lower_eq("PARTITIONS") {
        return set_data_from_partitions(catalog, visibility, &*ex()?, &sizes).map(Some);
    }
    if name.go_lower_eq("VIEWS") {
        return set_data_from_views(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("COLUMNS") {
        return set_data_for_columns(catalog, visibility, &*ex()?, ctx).map(Some);
    }
    if name.go_lower_eq("KEY_COLUMN_USAGE") {
        return set_data_from_key_column_usage(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("STATISTICS") {
        return set_data_for_statistics(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("TABLE_CONSTRAINTS") {
        return set_data_from_table_constraints(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("CHECK_CONSTRAINTS") {
        return set_data_from_check_constraints(catalog, visibility, &*ex()?, false).map(Some);
    }
    if name.go_lower_eq("TIDB_CHECK_CONSTRAINTS") {
        return set_data_from_check_constraints(catalog, visibility, &*ex()?, true).map(Some);
    }
    if name.go_lower_eq("KEYWORDS") {
        return Ok(Some(set_data_from_keywords()));
    }
    if name.go_lower_eq("TIFLASH_REPLICA") {
        return data_for_table_tiflash_replica(catalog, visibility).map(Some);
    }
    if name.go_lower_eq("REFERENTIAL_CONSTRAINTS") {
        return set_data_from_refer_const(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("CHARACTER_SETS") {
        return Ok(Some(set_data_from_character_sets()));
    }
    if name.go_lower_eq("ENGINES") {
        return Ok(Some(engines_rows()));
    }
    if name.go_lower_eq("TRIGGERS") {
        return Ok(Some(triggers_rows()));
    }
    if name.go_lower_eq("ROUTINES") {
        return Ok(Some(routines_rows()));
    }
    if name.go_lower_eq("EVENTS") {
        return Ok(Some(events_rows()));
    }
    if name.go_lower_eq("TIDB_INDEXES") {
        return set_data_from_indexes(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("METRICS_TABLES") {
        return Ok(Some(set_data_for_metric_tables()));
    }
    if name.go_lower_eq("PARAMETERS") {
        return Ok(Some(parameters_rows()));
    }
    if name.go_lower_eq("PLUGINS") {
        return Ok(Some(plugins_rows()));
    }
    if name.go_lower_eq("SEQUENCES") {
        return set_data_from_sequences(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("RESOURCE_GROUPS") {
        return Ok(Some(set_data_from_resource_groups(catalog)));
    }
    if name.go_lower_eq("COLLATIONS") {
        return Ok(Some(set_data_from_collations()));
    }
    if name.go_lower_eq("COLLATION_CHARACTER_SET_APPLICABILITY") {
        return Ok(Some(
            tidb_datatype::supported_collations()
                .iter()
                .map(|c| vec![text(&c.name), text(&c.charset_name)])
                .collect(),
        ));
    }
    if name.go_lower_eq("TIDB_MVIEWS") {
        return set_data_from_tidb_mviews(catalog, visibility, &*ex()?, &ctx.session_zone()).map(Some);
    }
    if name.go_lower_eq("TIDB_MLOGS") {
        return set_data_from_tidb_mlogs(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("TIDB_TABLE_MVIEW_DEPENDENCIES") {
        return set_data_from_tidb_table_mview_dependencies(catalog, visibility, &*ex()?).map(Some);
    }
    if name.go_lower_eq("SCHEMA_PRIVILEGES")
        || name.go_lower_eq("TABLE_PRIVILEGES")
        || name.go_lower_eq("COLUMN_PRIVILEGES")
    {
        // Declared but never retrieved in Go, even with grants present --
        // the header exists, the body never does.
        return Ok(Some(Vec::new()));
    }
    Ok(None)
}
/// Go `memtableRetriever.dataForTableTiFlashReplica`: one row per table with
/// a TiFlash replica. PROGRESS is read from the stores through the progress
/// cache; once a read exceeds `cse.columnar-collect-timeout`, this table and
/// the ones after it report 1 or 0 by their AVAILABLE.
///
/// # Errors
/// The stores of a schema with TiFlash replicas cannot be read from PD.
pub(crate) fn data_for_table_tiflash_replica(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    use tidb_domain_infosync::tiflash_manager;
    let log_table = |table_id: i64| tidb_log::Field::int("tableID", table_id);
    let listed = catalog.list_tables_with_special_attribute(|table| table.tiflash_replica.is_some());
    let mut rows = Vec::new();
    if listed.iter().all(|(_, tables)| tables.is_empty()) {
        return Ok(rows);
    }
    let (tiflash_stores, mut tikv_stores) = tiflash_manager::get_tiflash_progress_stores().map_err(DriverError::unsupported)?;
    if !tidb_config::config_tree::config::get_global_config().cse.is_columnar_store_enabled() {
        tikv_stores = Vec::new();
    }
    let (tiflash_stores, tikv_stores) = (std::sync::Arc::new(tiflash_stores), std::sync::Arc::new(tikv_stores));
    let mut circuit_breaker_triggered = false;
    for (schema, table) in listed.iter().flat_map(|(schema, tables)| tables.iter().map(move |table| (schema, table))) {
        let table = table.read();
        if !visibility.allows(schema.lowercase(), table.name.lowercase(), ANY_PRIV) {
            continue;
        }
        let Some(replica) = &table.tiflash_replica else { continue };
        let replica = replica.read();
        // The physical tables: the partitions, or the table itself.
        let partitions = table
            .get_partition_info()
            .map(|pi| pi.read().definitions.map_visible(|definition| definition.id))
            .filter(|ids| !ids.is_empty());
        let physical_ids = partitions.unwrap_or_else(|| vec![table.id]);
        let mut progress = 0.0;
        for physical_id in &physical_ids {
            if circuit_breaker_triggered {
                break;
            }
            match tiflash_manager::must_get_tiflash_progress_with_circuit_breaker(
                *physical_id,
                replica.count,
                &tiflash_stores,
                &tikv_stores,
            ) {
                Ok((physical_progress, triggered)) => {
                    progress += physical_progress;
                    circuit_breaker_triggered = triggered;
                }
                Err(error) => tidb_logutil::bg_logger().error(
                    "dataForTableTiFlashReplica error",
                    &[
                        log_table(table.id),
                        tidb_log::Field::int("partitionID", *physical_id),
                        tidb_log::Field::string("error", error),
                    ],
                ),
            }
        }
        if circuit_breaker_triggered {
            tidb_logutil::bg_logger().info(
                "dataForTableTiFlashReplica circuit breaker triggered",
                &[log_table(table.id)],
            );
            progress = f64::from(replica.available);
        } else {
            progress /= physical_ids.len() as f64;
        }
        rows.push(vec![
            text(schema.original()),
            text(table.name.original()),
            Datum::Int(table.id),
            Datum::Int(replica.count as i64),
            text(&replica.location_labels.iter().cloned().collect::<Vec<_>>().join(",")),
            Datum::Int(i64::from(replica.available)),
            Datum::Real(tidb_datatype::truncate(progress, 2)),
        ]);
    }
    Ok(rows)
}

/// Go `memtableRetriever.setDataFromKeyColumnUsage`.
fn set_data_from_key_column_usage(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        if ex.has_constraint_schema(schema.lowercase()) {
            key_column_usage_in_table(schema.original(), &table.read(), ex, &mut rows);
        }
    }
    Ok(rows)
}

/// Go `keyColumnUsageInTable`: the integer handle (`POSITION_IN_UNIQUE_
/// CONSTRAINT` 1), then every PRIMARY or UNIQUE index's visible key parts
/// (`NULL` position, the primary named `PRIMARY`), then each foreign key's
/// columns with their referenced column.
fn key_column_usage_in_table(schema: &str, table: &TableInfo, ex: &InfoSchemaBaseExtractor, rows: &mut Vec<Vec<Datum>>) {
    let table_name = table.name.original();
    if table.pk_is_handle && ex.has_primary_key() {
        if let Some(column) = table.get_pk_col_info() {
            rows.push(key_column_usage_row(schema, table_name, "PRIMARY", column.read().name.original(), 1, Datum::Int(1), None));
        }
    }
    let columns = name_to_col(table);
    for index in table.indices.iter_deref() {
        let index = index.read();
        let (name, filter_name) = if index.primary {
            ("PRIMARY", "primary")
        } else if index.unique {
            (index.name.original(), index.name.lowercase())
        } else {
            continue;
        };
        if !ex.has_constraint(filter_name) {
            continue;
        }
        for (key, position) in index.columns.iter_deref().zip(1..) {
            let column = columns[key.read().name.lowercase()].read();
            if !column.hidden {
                rows.push(key_column_usage_row(schema, table_name, name, column.name.original(), position, Datum::Null, None));
            }
        }
    }
    for foreign_key in table.foreign_keys.iter_deref() {
        let foreign_key = foreign_key.read();
        if !ex.has_constraint(foreign_key.name.lowercase()) {
            continue;
        }
        let ref_cols = foreign_key.ref_cols.snapshot();
        for (offset, column) in foreign_key.cols.snapshot().iter().enumerate() {
            rows.push(key_column_usage_row(
                schema,
                table_name,
                foreign_key.name.original(),
                columns[column.lowercase()].read().name.original(),
                offset as i64 + 1,
                Datum::Int(1),
                Some((
                    foreign_key.ref_schema.original(),
                    foreign_key.ref_table.original(),
                    ref_cols.get(offset).map_or("", |name| name.original()),
                )),
            ));
        }
    }
}

/// One `KEY_COLUMN_USAGE` row; `reference` is a foreign key's referenced
/// `(schema, table, column)`.
fn key_column_usage_row(
    schema: &str,
    table_name: &str,
    constraint_name: &str,
    column_name: &str,
    ordinal_position: i64,
    position_in_unique: Datum,
    reference: Option<(&str, &str, &str)>,
) -> Vec<Datum> {
    let (referenced_schema, referenced_table, referenced_column) = reference.map_or(
        (Datum::Null, Datum::Null, Datum::Null),
        |(schema, table, column)| (text(schema), text(table), text(column)),
    );
    vec![
        text(CATALOG),
        text(schema),
        text(constraint_name),
        text(CATALOG),
        text(schema),
        text(table_name),
        text(column_name),
        Datum::Int(ordinal_position),
        position_in_unique,
        referenced_schema,
        referenced_table,
        referenced_column,
    ]
}

/// Go `memtableRetriever.setDataForStatistics`.
fn set_data_for_statistics(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        set_data_for_statistics_in_table(schema.original(), &table.read(), ex, &mut rows);
    }
    Ok(rows)
}

/// Go `setDataForStatisticsInTable`: the integer handle as `PRIMARY`, then
/// one row per key part of every public index. An expression key part reads
/// `COLUMN_NAME` `NULL` beside its expression, and a prefix part reports its
/// length in `SUB_PART`.
fn set_data_for_statistics_in_table(schema: &str, table: &TableInfo, ex: &InfoSchemaBaseExtractor, rows: &mut Vec<Vec<Datum>>) {
    let table_name = table.name.original();
    if table.pk_is_handle && ex.has_primary_key() {
        if let Some(column) = table.get_pk_col_info() {
            rows.push(statistics_row(
                schema,
                table_name,
                StatisticsIndex { name: "PRIMARY", unique: true, comment: "", visible: true },
                StatisticsKeyPart {
                    sequence: 1,
                    column_name: text(column.read().name.original()),
                    sub_part: Datum::Null,
                    nullable: false,
                    expression: Datum::Null,
                },
            ));
        }
    }
    let columns = name_to_col(table);
    for index in table.indices.iter_deref() {
        let index = index.read();
        if index.state != SchemaState::PUBLIC || !ex.has_index(index.name.lowercase()) {
            continue;
        }
        for (key, sequence) in index.columns.iter_deref().zip(1..) {
            let key = key.read();
            let column = columns[key.name.lowercase()].read();
            let (column_name, expression) = key_part_cells(&column);
            rows.push(statistics_row(
                schema,
                table_name,
                StatisticsIndex {
                    name: index.name.original(),
                    unique: index.unique,
                    comment: &index.comment,
                    visible: !index.invisible,
                },
                StatisticsKeyPart {
                    sequence,
                    column_name,
                    sub_part: sub_part(key.length),
                    nullable: !column.field_type.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL),
                    expression,
                },
            ));
        }
    }
}

struct StatisticsIndex<'a> {
    name: &'a str,
    unique: bool,
    comment: &'a str,
    visible: bool,
}

struct StatisticsKeyPart {
    sequence: i64,
    column_name: Datum,
    sub_part: Datum,
    nullable: bool,
    expression: Datum,
}

/// One `STATISTICS` row.
fn statistics_row(
    schema: &str,
    table_name: &str,
    index: StatisticsIndex<'_>,
    part: StatisticsKeyPart,
) -> Vec<Datum> {
    vec![
        text(CATALOG),
        text(schema),
        text(table_name),
        // Go `setDataForStatisticsInTable` writes the STRING "1"/"0" here,
        // which is why the declared type is `varchar(1)` and not an integer.
        text(if index.unique { "0" } else { "1" }),
        text(schema),
        text(index.name),
        Datum::Int(part.sequence),
        part.column_name,
        text("A"),
        // Go reports no cardinality estimate here.
        Datum::Int(0),
        part.sub_part,
        Datum::Null,
        text(if part.nullable { "YES" } else { "" }),
        text("BTREE"),
        text(""),
        text(index.comment),
        text(if index.visible { "YES" } else { "NO" }),
        part.expression,
    ]
}

/// Go `memtableRetriever.setDataFromTableConstraints`.
fn set_data_from_table_constraints(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, PrivMask::Table)? {
        if !ex.has_constraint_schema(schema.lowercase()) {
            continue;
        }
        let table = table.read();
        let mut push = |name: &str, constraint_type: &str| {
            rows.push(vec![
                text(CATALOG),
                text(schema.original()),
                text(name),
                text(schema.original()),
                text(table.name.original()),
                text(constraint_type),
            ]);
        };
        if table.pk_is_handle && ex.has_primary_key() {
            push("PRIMARY", "PRIMARY KEY");
        }
        for index in table.indices.iter_deref() {
            let index = index.read();
            if index.primary {
                if ex.has_primary_key() {
                    push("PRIMARY", "PRIMARY KEY");
                }
            } else if index.unique && ex.has_constraint(index.name.lowercase()) {
                push(index.name.original(), "UNIQUE");
            }
        }
        for foreign_key in table.foreign_keys.iter_deref() {
            let foreign_key = foreign_key.read();
            if ex.has_constraint(foreign_key.name.lowercase()) {
                push(foreign_key.name.original(), "FOREIGN KEY");
            }
        }
        for constraint in table.constraints.iter_deref() {
            let constraint = constraint.read();
            // CHECK_CONSTRAINTS reports only public constraints.
            if constraint.state == SchemaState::PUBLIC && ex.has_constraint(constraint.name.lowercase()) {
                push(constraint.name.original(), "CHECK");
            }
        }
    }
    Ok(rows)
}

/// Go `memtableRetriever.setDataFromReferConst`.
fn set_data_from_refer_const(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        let table = table.read();
        if !table.is_base_table() {
            continue;
        }
        for foreign_key in table.foreign_keys.iter_deref() {
            let foreign_key = foreign_key.read();
            if !ex.has_constraint(foreign_key.name.lowercase()) {
                continue;
            }
            let ref_schema = match foreign_key.ref_schema.original() {
                "" => schema.original(),
                ref_schema => ref_schema,
            };
            rows.push(vec![
                text(CATALOG),
                text(schema.original()),
                text(foreign_key.name.original()),
                text(CATALOG),
                text(ref_schema),
                text("PRIMARY"),
                text("NONE"),
                text(referential_rule(foreign_key.on_update)),
                text(referential_rule(foreign_key.on_delete)),
                text(table.name.original()),
                text(foreign_key.ref_table.original()),
            ]);
        }
    }
    Ok(rows)
}

/// Go `setDataFromReferConst`'s update/delete rule: `NO ACTION` unless the
/// stored option is set.
fn referential_rule(action: i64) -> &'static str {
    if action != 0 {
        tidb_ast::ReferOptionType::from(action).sql()
    } else {
        "NO ACTION"
    }
}

/// Go `setDataFromCheckConstraints` and `setDataFromTiDBCheckConstraints`:
/// each PUBLIC check constraint of a table the session holds any table
/// privilege on, its clause parenthesized; the TiDB form adds the table's
/// name and ID.
fn set_data_from_check_constraints(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    tidb_form: bool,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, PrivMask::Table)? {
        let table = table.read();
        for constraint in table.constraints.iter_deref() {
            let constraint = constraint.read();
            if constraint.state != SchemaState::PUBLIC || !ex.has_constraint(constraint.name.lowercase()) {
                continue;
            }
            let mut row = vec![
                text(CATALOG),
                text(schema.original()),
                text(constraint.name.original()),
                text(&format!("({})", constraint.expr_string)),
            ];
            if tidb_form {
                row.push(text(table.name.original()));
                row.push(Datum::Int(table.id));
            }
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Go `setDataFromKeywords` (`infoschema_reader.go:4055`): `parser.Keywords`
/// in its own order, RESERVED as 1 or 0.
fn set_data_from_keywords() -> Vec<Vec<Datum>> {
    tidb_lexer::KEYWORDS
        .iter()
        .map(|keyword| vec![text(keyword.word), Datum::Int(i64::from(keyword.reserved))])
        .collect()
}

/// The schemas `ex` lists that `SCHEMATA` and `SCHEMATA_EXTENSIONS` show.
///
/// Go asks for `RequestVerification(schema, "", "", AllPrivMask)` -- a GLOBAL
/// or `mysql.db` privilege, NOT the wider `DBIsVisible` that `SHOW DATABASES`
/// uses. The two answers really do differ and the difference is measured: an
/// account holding only `GRANT SELECT(a) ON d1.t` (or only
/// `GRANT SELECT ON d1.t`) sees `d1` in `SHOW DATABASES` and does NOT see it
/// here.
fn list_visible_schemas(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Vec<GoShared<tidb_model::db::DBInfo>> {
    ex.list_schemas(catalog)
        .iter()
        .filter(|schema| visibility.allows(schema.lowercase(), "", ANY_PRIV))
        .filter_map(|schema| catalog.schema_by_name(schema.lowercase()))
        .collect()
}

/// `value`, or `default` when nothing is stored.
fn or_default<'a>(value: &'a str, default: &'a str) -> &'a str {
    if value.is_empty() {
        default
    } else {
        value
    }
}

/// Go `memtableRetriever.setDataFromSchemata`.
fn set_data_from_schemata(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility, ex: &InfoSchemaBaseExtractor) -> Vec<Vec<Datum>> {
    list_visible_schemas(catalog, visibility, ex)
        .iter()
        .map(|schema| {
            let schema = schema.read();
            vec![
                text(CATALOG),
                text(schema.name.original()),
                text(or_default(&schema.charset, CHARSET)),
                text(or_default(&schema.collate, COLLATION)),
                Datum::Null,
                schema.placement_policy_ref.as_ref().map_or(Datum::Null, |policy| text(policy.read().name.original())),
            ]
        })
        .collect()
}

/// Go `setDataFromSchemataExtensions` (bf712cf67f6): each visible schema's
/// options, `READ ONLY=1` for a read-only one.
fn set_data_from_schemata_extensions(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Vec<Vec<Datum>> {
    const READ_ONLY: &str = "READ ONLY=1";
    list_visible_schemas(catalog, visibility, ex)
        .iter()
        .map(|schema| {
            let schema = schema.read();
            vec![text(CATALOG), text(schema.name.original()), text(if schema.read_only { READ_ONLY } else { "" })]
        })
        .collect()
}

/// Go `memtableRetriever.setDataFromPartitions`.
///
/// EVERY listed table produces at least one row. An unpartitioned one gets a
/// single row whose partition columns are all NULL -- not zero rows -- so a
/// client joining against this table still sees it; only a predicate on the
/// partition's name or ID leaves it out.
///
/// CREATE_TIME is in the server's zone here, not in the session's as in
/// TABLES.
fn set_data_from_partitions(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    sizes: &TableSizeReader<'_>,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let zone = &tidb_datatype::SessionTimeZone::Local;
    let listed = ex.list_schemas_and_tables(catalog).map_err(|error| error.to_mysql_error())?;
    let stats_sizes = sizes.build_table_size_stats(catalog, &listed);
    let mut rows = Vec::new();
    for (schema, table) in &listed {
        let table = table.read();
        if !visibility.allows(schema.lowercase(), table.name.lowercase(), PrivMask::Select) {
            continue;
        }
        let affinity = table.affinity.as_ref().map_or(Datum::Null, |affinity| text(&affinity.read().level));
        let create_time = update_time_datum(table.update_ts, zone);
        // One row of the physical table `id`; the cells of `partition`:
        // name, ordinal, method, expression, description, comment, policy
        // and storage class.
        let row = |id: i64, partition: Option<[Datum; 8]>| {
            let row_count = stats_sizes.get_table_rows(id);
            let (data_length, index_length) = get_data_and_index_length(&*stats_sizes, &table, id, row_count);
            // Go: `uint64(0)` of a partition, NULL for an unpartitioned table.
            let zero = if partition.is_some() { Datum::UInt(0) } else { Datum::Null };
            let partition_id = if partition.is_some() { Datum::Int(id) } else { Datum::Null };
            let [name, ordinal, method, expression, description, comment, policy, storage_class] =
                partition.unwrap_or([const { Datum::Null }; 8]);
            vec![
                text(CATALOG),
                text(schema.original()),
                text(table.name.original()),
                name,
                Datum::Null,
                ordinal,
                Datum::Null,
                method,
                Datum::Null,
                expression,
                Datum::Null,
                description,
                Datum::UInt(row_count),
                Datum::UInt(data_length.checked_div(row_count).unwrap_or(0)),
                Datum::UInt(data_length),
                zero.clone(),
                Datum::UInt(index_length),
                zero,
                create_time.clone(),
                Datum::Null,
                Datum::Null,
                Datum::Null,
                comment,
                Datum::Null,
                Datum::Null,
                partition_id,
                policy,
                affinity.clone(),
                storage_class,
            ]
        };
        let Some(partition) = table.get_partition_info() else {
            if !ex.has_partition_pred() && !ex.has_partition_id_pred() {
                rows.push(row(table.id, None));
            }
            continue;
        };
        let partition = partition.read();
        let (method, expression) = partition_method_and_expr(&partition)?;
        for (definition, ordinal) in partition.definitions.snapshot().iter().zip(1..) {
            if !ex.has_partition(definition.name.lowercase()) || !ex.has_partition_id(definition.id) {
                continue;
            }
            rows.push(row(
                definition.id,
                Some([
                    text(definition.name.original()),
                    Datum::Int(ordinal),
                    text(method),
                    text(&expression),
                    text(&partition_description(&partition, definition)),
                    text(&definition.comment),
                    definition.placement_policy_ref.as_ref().map_or(Datum::Null, |policy| text(policy.read().name.original())),
                    text(&definition.storage_class_string()),
                ]),
            ));
        }
    }
    Ok(rows)
}

/// `PARTITION_METHOD` and `PARTITION_EXPRESSION`: Go names the COLUMNS forms
/// differently from the expression forms and prints the column list in place
/// of the expression.
fn partition_method_and_expr(partition: &tidb_model::partition::PartitionInfo) -> Result<(&'static str, String), DriverError> {
    use tidb_ast::PartitionType;
    let columns = partition.columns.snapshot();
    if columns.is_empty() {
        return Ok((partition.partition_type.sql(), partition.expr.clone()));
    }
    let method = match partition.partition_type {
        PartitionType::RANGE => "RANGE COLUMNS",
        PartitionType::LIST => "LIST COLUMNS",
        PartitionType::KEY => "KEY",
        other => {
            return Err(DriverError::unsupported(format!(
                "Inconsistent partition type, have type {}, but with COLUMNS > 0 ({})",
                other.sql(),
                columns.len()
            )))
        }
    };
    Ok((method, columns.iter().map(|column| format!("`{}`", column.original())).collect::<Vec<_>>().join(",")))
}

/// `PARTITION_DESCRIPTION`: the RANGE bounds joined by commas, or the LIST
/// tuples with multi-column ones parenthesised; empty for HASH and KEY.
fn partition_description(partition: &tidb_model::partition::PartitionInfo, definition: &tidb_model::partition::PartitionDefinition) -> String {
    match partition.partition_type {
        tidb_ast::PartitionType::RANGE => definition.less_than.snapshot().join(","),
        tidb_ast::PartitionType::LIST => definition
            .in_values
            .snapshot()
            .into_iter()
            .map(|tuple| {
                let tuple = tuple.snapshot();
                if tuple.len() == 1 {
                    tuple[0].clone()
                } else {
                    format!("({})", tuple.join(","))
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        _ => String::new(),
    }
}

/// Go `memtableRetriever.setDataForAttributes`: each label rule naming a
/// table or partition that still exists, and whose table the session may
/// SELECT from. A malformed rule is skipped (Go logs it).
pub fn set_data_for_attributes(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    codec: &dyn tidb_ddl_label::LabelCodec,
) -> Result<Vec<Vec<Datum>>, crate::DriverError> {
    use tidb_ddl_label as ddl_label;
    // Go `infosync.GetAllLabelRules`: the node's label-rule manager, the
    // rules of the store's keyspace.
    let mut rules = tidb_domain_infosync::label_manager::label_rule_manager().get_all_label_rules(codec);
    let mut skip_validate_table = false;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockOutputOfAttributes").is_some() {
        let rule = |id: &str, start_key: &str, end_key: &str| ddl_label::Rule {
            id: id.to_owned(),
            labels: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(
                [("merge_option", "allow"), ("db", "test"), ("table", "test_label")]
                    .map(|(key, value)| ddl_label::RegionLabel {
                        key: key.to_owned(),
                        value: value.to_owned(),
                        ..Default::default()
                    })
                    .to_vec(),
            ),
            rule_type: "key-range".to_owned(),
            data: Some(tidb_model::GoShared::new(serde_json::json!([{ "start_key": start_key, "end_key": end_key }]))),
            ..Default::default()
        };
        rules = Ok(vec![
            rule("schema/test/test_label", "7480000000000000ff395f720000000000fa", "7480000000000000ff3a5f720000000000fa"),
            rule("invalidIDtest", "7480000000000000ff395f720000000000fa", "7480000000000000ff3a5f720000000000fa"),
            rule("schema/test/test_label", "aaaaa", "bbbbb"),
        ]);
        skip_validate_table = true;
    }
    let rules = rules.map_err(|error| {
        crate::DriverError::unsupported(format!("get the label rules failed: {error}"))
    })?;
    let mut rows = Vec::with_capacity(rules.len());
    for rule in rules {
        let skipped = |message: &str, error: String| {
            tidb_logutil::bg_logger()
                .warn(message, &[tidb_log::Field::string("ID", &rule.id), tidb_logutil::zap_error(error)]);
        };
        let (db_name, table_name, partition_name) = match check_rule(&rule) {
            Ok(names) => names,
            Err(error) => {
                skipped("check table-rule failed", error);
                continue;
            }
        };
        let table_id = match decode_table_id_from_rule(&rule) {
            Ok(table_id) => table_id,
            Err(error) => {
                skipped("decode table ID from rule failed", error);
                continue;
            }
        };
        if !skip_validate_table
            && table_or_partition_not_exist(catalog, &db_name, &table_name, &partition_name, table_id)
        {
            continue;
        }
        if table_name.is_empty()
            || db_name.is_empty()
            || !visibility.allows(&db_name, &table_name, PrivMask::Select)
        {
            continue;
        }
        let labels = rule.labels.with_visible(ddl_label::restore_region_labels);
        let ranges = rule
            .data
            .as_ref()
            .map(|data| match &*data.read() {
                serde_json::Value::Array(items) => items
                    .iter()
                    .filter_map(serde_json::Value::as_object)
                    .map(|range| {
                        format!(
                            "[{}, {}]",
                            go_sprint_any(range.get("start_key")),
                            go_sprint_any(range.get("end_key"))
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
                _ => String::new(),
            })
            .unwrap_or_default();
        rows.push(vec![
            text(&ddl_label::restore_rule_id(&rule.id)),
            text(&rule.rule_type),
            text(&labels),
            text(&ranges),
        ]);
    }
    Ok(rows)
}

/// Go `DDLJobsReaderExec`: the history newest-first, each job rendered by
/// `appendJobToChunk` and kept when the session holds any privilege on the
/// table it names. `tz` is Go's `DDLJobRetriever.TZLoc`, the zone of the time
/// columns.
pub fn ddl_jobs_rows(
    jobs: &[tidb_model::Job],
    visibility: &SchemaVisibility,
    catalog: &crate::SessionExtendedInfoSchema,
    tz: &tidb_datatype::SessionTimeZone,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for job in jobs {
        let job_rows = crate::ddl_jobs::ddl_job_rows(job, false, catalog, tz);
        let (schema, table) = (job_rows[0][1].get_string().go_to_lower(), job_rows[0][2].get_string().go_to_lower());
        if !visibility.allows(&schema, &table, PrivMask::Any) {
            continue;
        }
        rows.extend(job_rows);
    }
    rows
}

/// Go's `%s` of a decoded JSON value: a string prints as itself, a missing
/// key as `%!s(<nil>)`.
fn go_sprint_any(value: Option<&serde_json::Value>) -> String {
    match value {
        None | Some(serde_json::Value::Null) => "%!s(<nil>)".to_owned(),
        Some(serde_json::Value::String(text)) => text.clone(),
        Some(other) => format!("%!s({other})"),
    }
}

/// Go `checkRule`: the schema, table and (possibly empty) partition a rule
/// ID names, or why the rule is malformed.
fn check_rule(
    rule: &tidb_ddl_label::Rule,
) -> Result<(String, String, String), String> {
    use tidb_ddl_label::{ID_PREFIX, KEYSPACE_PREFIX};
    let parts = rule.id.split('/').collect::<Vec<_>>();
    if parts.len() < 3 {
        return Err(format!("invalid label rule ID: {}", rule.id));
    }
    if rule.rule_type.is_empty() {
        return Err("empty label rule type".to_owned());
    }
    if rule.labels.with_visible(<[_]>::is_empty) {
        return Err("the label rule has no label".to_owned());
    }
    if rule.data.is_none() {
        return Err("the label rule has no data".to_owned());
    }
    let mut id_offset = 0;
    if tidb_config_kerneltype::is_next_gen() && parts[0] == KEYSPACE_PREFIX {
        if parts.len() < 5 {
            return Err(format!("invalid keyspace label rule ID: {}", rule.id));
        }
        id_offset = 2;
    }
    if parts[id_offset] != ID_PREFIX || parts.len() < id_offset + 3 {
        return Err(format!("invalid label rule ID: {}", rule.id));
    }
    Ok((
        parts[id_offset + 1].to_owned(),
        parts[id_offset + 2].to_owned(),
        parts
            .get(id_offset + 3)
            .copied()
            .unwrap_or_default()
            .to_owned(),
    ))
}

/// Go `decodeTableIDFromRule`: the table ID the first key range's start key
/// encodes.
fn decode_table_id_from_rule(rule: &tidb_ddl_label::Rule) -> Result<i64, String> {
    let data = rule.data.as_ref().map(tidb_model::GoShared::read);
    let Some(first) = data.as_ref().and_then(|data| data.as_array()?.first()) else {
        return Err(format!("there is no data in rule {}", rule.id));
    };
    let first = first.as_object().ok_or_else(|| format!("get the label rules {} failed", rule.id))?;
    let start_key = go_sprint_any(first.get("start_key"));
    let mut key = tidb_goruntime::go_hex::decode_string(&start_key)
        .map_err(|_| format!("decode key from start_key {start_key} in rule {} failed", rule.id))?;
    if let Ok((_, decoded)) = tidb_codec::decode_bytes(&key) {
        key = decoded;
    }
    match tidb_tablecodec::table_key::decode_table_id(&key) {
        0 => Err(format!("decode tableID from key {} in rule {} failed", String::from_utf8_lossy(&key), rule.id)),
        table_id => Ok(table_id),
    }
}

/// Go `tableOrPartitionNotExist`.
fn table_or_partition_not_exist(
    catalog: &SessionExtendedInfoSchema,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    table_id: i64,
) -> bool {
    if partition_name.is_empty() {
        !matches!(
            catalog.table_in(db_name, table_name),
            Some(TableEntry::Kv(table)) if table.table_id() == table_id
        )
    } else {
        catalog.find_table_by_partition_id(table_id).is_none()
    }
}

/// A `DATETIME` for a table's `UpdateTS` TSO in the session zone (Go
/// `types.FromGoTime(table.GetUpdateTime().In(loc))`), NULL for a table whose
/// creating tier recorded no TSO.
pub fn update_time_datum(update_ts: u64, zone: &tidb_datatype::SessionTimeZone) -> Datum {
    use chrono::TimeZone;
    // Go `TSConvert2Time`: a table that never recorded a TSO (the seeded
    // `metrics_schema` ones) reads as the epoch in the session zone.
    zone.timestamp_millis_opt(tidb_model::GoTime::from_tso(update_ts).unix_milli())
        .single()
        .map_or(Datum::Null, datetime_datum)
}

/// Go `types.NewTime(types.FromGoTime(moment), mysql.TypeDatetime, 0)`.
pub(crate) fn datetime_datum<Zone: chrono::TimeZone>(moment: chrono::DateTime<Zone>) -> Datum {
    tidb_datatype::Time::new(tidb_datatype::from_go_time(moment), tidb_datatype::TimeType::DateTime, 0)
        .map_or(Datum::Null, Datum::Time)
}

/// What `TABLES` and `PARTITIONS` read their size columns with.
pub struct TableSizeReader<'a> {
    /// The statement's statistics, the in-process store's own.
    pub stats_handle: &'a tidb_stats_handle::StatsHandle,
    /// A node's reads of `mysql.stats_meta` and `mysql.stats_histograms`.
    pub provider: Option<&'a dyn TableStorageStatsProvider>,
    /// Go `needColLength`: whether the column sizes are asked for, or only
    /// `TABLE_ROWS`; `None` when no size column is.
    pub need_col_length: Option<bool>,
}

impl<'a> TableSizeReader<'a> {
    /// Go `memtableRetriever.buildTableSizeStats` of the listed tables. A
    /// read failure only affects the size columns, which read zero.
    fn build_table_size_stats(&self, catalog: &'a SessionExtendedInfoSchema, listed: &[SchemaAndTable]) -> Box<dyn TableSizeSource + 'a> {
        let Some(need_col_length) = self.need_col_length else {
            return Box::<TableRowStatsSnapshot>::default();
        };
        let Some(provider) = self.provider else {
            // The in-process store is its own statistics handle.
            return Box::new(CatalogTableStatistics(catalog, self.stats_handle));
        };
        // A partitioned table's own ID too: its global indexes count there.
        let ids: Vec<i64> = listed.iter().flat_map(|(_, table)| table.read().physical_table_ids()).collect();
        Box::new(provider.load_table_row_stats(&ids, need_col_length).unwrap_or_else(|error| {
            tidb_logutil::bg_logger().warn("cannot read stats for tables", &[tidb_logutil::zap_error(error)]);
            TableRowStatsSnapshot::default()
        }))
    }
}

/// How many columns `TABLES` has.
const TABLES_COLUMNS: usize = 28;

/// Go `onlySchemaOrTableColumns`.
fn only_schema_or_table_columns(columns: &[String]) -> bool {
    columns.len() <= 3
        && columns.iter().all(|column| matches!(column.go_to_lower().as_str(), "table_schema" | "table_name" | "table_catalog"))
}

/// Go `memtableRetriever.setDataFromTables`.
fn set_data_from_tables(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    columns: &[String],
    sizes: &TableSizeReader<'_>,
    ctx: &crate::StmtContext,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    // The names alone are in the version-2 infoschema's index: no table is
    // loaded. It does not hold the session's temporary tables.
    if let Some(v2) = catalog.v2().filter(|_| only_schema_or_table_columns(columns) && ex.only_schema_or_table_col_predicates()) {
        v2.iterate_all_table_items(|item| {
            let (schema, table) = (item.db_name.lowercase(), item.table_name.lowercase());
            if ex.has_table_name(table) && ex.has_table_schema(schema) && visibility.allows(schema, table, ANY_PRIV) {
                let mut row = vec![text(CATALOG), text(item.db_name.original()), text(item.table_name.original())];
                row.resize(TABLES_COLUMNS, Datum::Null);
                rows.push(row);
            }
            true
        });
        return Ok(rows);
    }
    let listed = ex.list_schemas_and_tables(catalog).map_err(|error| error.to_mysql_error())?;
    let stats_sizes = sizes.build_table_size_stats(catalog, &listed);
    for (schema, table) in &listed {
        let table = table.read();
        if visibility.allows(schema.lowercase(), table.name.lowercase(), ANY_PRIV) {
            rows.push(set_data_from_one_table(catalog, schema, &table, &*stats_sizes, ctx));
        }
    }
    Ok(rows)
}

/// Go `memtableRetriever.setDataFromOneTable`.
///
/// A view has no storage: every cell about it is NULL, `TABLE_TYPE` and
/// `TABLE_COMMENT` both say `VIEW`, and `TIDB_PK_TYPE` still reports
/// `NONCLUSTERED`.
fn set_data_from_one_table(
    catalog: &SessionExtendedInfoSchema,
    schema: &CiString,
    table: &TableInfo,
    stats_sizes: &dyn TableSizeSource,
    ctx: &crate::StmtContext,
) -> Vec<Datum> {
    // Go `table.GetUpdateTime().In(loc)`: the last DDL's TSO in the session's
    // zone, the epoch for a table that never recorded one.
    let create_time = update_time_datum(table.update_ts, &ctx.session_zone());
    let mut row = vec![text(CATALOG), text(schema.original()), text(table.name.original())];
    if table.is_view() {
        row.push(text("VIEW"));
        row.resize(TABLES_COLUMNS, Datum::Null);
        row[14] = create_time;
        row[20] = text("VIEW");
        row[21] = Datum::Int(table.id);
        row[23] = text("NONCLUSTERED");
        return row;
    }
    let table_type = if table.is_sequence() {
        "SEQUENCE"
    } else if tidb_metadef::is_mem_db(schema.lowercase()) {
        "SYSTEM VIEW"
    } else {
        "BASE TABLE"
    };
    let create_options = if table.get_partition_info().is_some() {
        "partitioned"
    } else if table.table_cache_status_type == tidb_model::table::TableCacheStatusType::ENABLE {
        "cached=on"
    } else {
        ""
    };
    let (row_count, average_row_length, data_length, index_length) = estimate_data_length(stats_sizes, table);
    row.extend([
        text(table_type),
        text("InnoDB"),
        Datum::UInt(10),
        text("Compact"),
        Datum::UInt(row_count),
        Datum::UInt(average_row_length),
        Datum::UInt(data_length),
        Datum::UInt(0),
        Datum::UInt(index_length),
        Datum::UInt(0),
        // NULL without an auto-increment column (Go `HasAutoIncrementColumn`).
        table.get_auto_increment_col_info().map_or(Datum::Null, |_| Datum::Int(get_auto_increment_id(catalog, table, ctx))),
        create_time,
        Datum::Null,
        Datum::Null,
        text(or_default(&table.collate, COLLATION)),
        Datum::Null,
        text(create_options),
        text(&table.comment),
        Datum::Int(table.id),
        get_sharding_info(schema.lowercase(), table),
        text(if table.has_clustered_index() { "CLUSTERED" } else { "NONCLUSTERED" }),
        table.placement_policy_ref.as_ref().map_or(Datum::Null, |policy| text(policy.read().name.original())),
        text(&table.mode.to_string()),
        table.affinity.as_ref().map_or(Datum::Null, |affinity| text(&affinity.read().level)),
        text(&table.storage_class_string()),
    ]);
    row
}

/// Go `getAutoIncrementID`: the allocator's `Base() + 1`, 0 while it has
/// drawn nothing. Under infoschema v2 a table the cache does not hold
/// reports 0: "Loading table info from kv storage invalidates the cached
/// auto_increment id."
fn get_auto_increment_id(catalog: &SessionExtendedInfoSchema, table: &TableInfo, ctx: &crate::StmtContext) -> i64 {
    if catalog.v2().is_some_and(|v2| !v2.table_is_cached(table.id)) {
        return 0;
    }
    catalog
        .table_by_id(table.id)
        .and_then(|(_, table)| table.allocated_auto_increment(Some(ctx as &dyn tidb_tblctx::MutateContext)))
        .unwrap_or(0)
}

/// Go `memtableRetriever.setDataFromViews`.
fn set_data_from_views(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        let table = table.read();
        let Some(view) = &table.view else { continue };
        let view = view.read();
        rows.push(vec![
            text(CATALOG),
            text(schema.original()),
            text(table.name.original()),
            text(&view.select_stmt),
            text(view.check_option.sql()),
            text("NO"),
            text(&view.definer.as_deref().map(ToString::to_string).unwrap_or_default()),
            text(view.security.sql()),
            // The session's connection charset and collation at CREATE VIEW.
            text(or_default(&table.charset, CHARSET)),
            text(or_default(&table.collate, COLLATION)),
        ]);
    }
    Ok(rows)
}

/// Go `infoschema.GetShardingInfo`: the AUTO_RANDOM branch prints the shard
/// bit count (with a RANGE BITS suffix only when the range bits are
/// non-default), then SHARD_BITS, then the two NOT_SHARDED forms. NULL for a
/// view and for a table of a system schema.
fn get_sharding_info(schema: &str, table: &TableInfo) -> Datum {
    if table.is_view() || tidb_metadef::is_mem_or_sys_db(schema) {
        return Datum::Null;
    }
    text(&if table.contains_auto_random_bits() {
        match table.auto_random_range_bits {
            0 | 64 => format!("PK_AUTO_RANDOM_BITS={}", table.auto_random_bits),
            range_bits => format!("PK_AUTO_RANDOM_BITS={}, RANGE BITS={range_bits}", table.auto_random_bits),
        }
    } else if table.shard_row_id_bits > 0 {
        format!("SHARD_BITS={}", table.shard_row_id_bits)
    } else if table.pk_is_handle {
        "NOT_SHARDED(PK_IS_HANDLE)".to_owned()
    } else {
        "NOT_SHARDED".to_owned()
    })
}

/// Go `hugeMemTableRetriever.setDataForColumns`: one row per column of every
/// listed table.
///
/// The only retriever that does NOT filter with `AllPrivMask`: Go's
/// `setDataForColumnsWithOneTable` walks `mysql.AllColumnPrivs` and admits
/// the table when ANY of `SELECT`/`INSERT`/`UPDATE`/`REFERENCES` is held, so
/// a table reachable only through, say, a `DROP` grant lists no columns.
fn set_data_for_columns(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    ctx: &crate::StmtContext,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for schema in ex.list_schemas(catalog) {
        for (schema, table) in ex.list_tables(&schema, catalog).map_err(|error| error.to_mysql_error())? {
            let table = table.read();
            if visibility.allows(schema.lowercase(), table.name.lowercase(), PrivMask::Column) {
                data_for_columns_in_table(catalog, visibility, ex, &schema, &table, ctx, &mut rows);
            }
        }
    }
    Ok(rows)
}

/// Go `hugeMemTableRetriever.dataForColumnsInTable`. A view's column types
/// are its body's, resolved now rather than at CREATE; every other cell of
/// its columns is the stored column's, which has none. A body that no longer
/// resolves lists no column and leaves a warning.
fn data_for_columns_in_table(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    schema: &CiString,
    table: &TableInfo,
    ctx: &crate::StmtContext,
    rows: &mut Vec<Vec<Datum>>,
) {
    let view_types = if table.is_view() {
        match crate::view::planned_view_column_types(table, schema.original(), catalog, ctx) {
            Ok(types) => types,
            Err(error) => {
                ctx.append_mysql_error(tidb_context::WarningLevel::Warning, &error.to_mysql_error());
                return;
            }
        }
    } else {
        Vec::new()
    };
    let privileges = visibility.column_privileges(schema.lowercase(), table.name.lowercase());
    for (column, ordinal) in ex.list_columns(table) {
        let column = column.read();
        if column.state != SchemaState::PUBLIC {
            continue;
        }
        let field_type = view_types.get(column.offset as usize).and_then(Option::as_ref).unwrap_or(&column.field_type);
        let cells = type_cells(field_type);
        let desc = crate::show::columns::new_col_desc(&column);
        rows.push(vec![
            text(CATALOG),
            text(schema.original()),
            text(table.name.original()),
            text(column.name.original()),
            Datum::Int(ordinal),
            desc.default_value.map_or(Datum::Null, |stored| column_default(table.name.original(), &column, stored, ctx)),
            text(desc.null),
            text(&data_type_of(field_type)),
            cells.char_max,
            cells.char_octet,
            cells.numeric_precision,
            cells.numeric_scale,
            cells.datetime_precision,
            desc.charset,
            desc.collation,
            text(&field_type.info_schema_str(strict_integer_display_width())),
            text(desc.key),
            text(&desc.extra),
            text(&privileges),
            text(&column.comment),
            text(&column.generated_expr_string),
            if column.has_srid { Datum::UInt(column.srid.into()) } else { Datum::Null },
        ]);
    }
}

/// `COLUMN_DEFAULT` of a column whose description holds `stored`. A
/// TIMESTAMP default that has no value keeps its stored text, where SHOW
/// COLUMNS fails.
fn column_default(table_name: &str, column: &ColumnInfo, stored: Vec<u8>, ctx: &crate::StmtContext) -> Datum {
    let zone = ctx.session_zone();
    let converted =
        crate::show::columns::timestamp_default_text(table_name, column, &stored, ctx.query_default_conversion_flags(), &zone);
    if let Ok(Some(converted)) = converted {
        return text(&converted);
    }
    if column.field_type.code() == FieldTypeCode::Bit && !column.default_is_expr {
        return text(&tidb_datatype::BinaryLiteral::from(stored).to_bit_literal_string(true));
    }
    Datum::Bytes(stored)
}

/// The `COLUMNS` cells a column's type alone decides.
struct TypeCells {
    char_max: Datum,
    char_octet: Datum,
    numeric_precision: Datum,
    numeric_scale: Datum,
    datetime_precision: Datum,
}

/// Go `dataForColumnsInTable`'s type cells: SET reports the summed element
/// lengths plus the separating commas, ENUM its longest element, a string
/// type its length, a fractionable type its precision, a numeric type its
/// precision and scale, and the NULL type zero lengths. The octet length is
/// `calcCharOctLength`, the charset's bytes per character times the length.
fn type_cells(field_type: &FieldType) -> TypeCells {
    let code = field_type.code();
    let (default_flen, default_decimal) = code.get_default_field_length_and_decimal();
    let flen = if field_type.flen() == UNSPECIFIED_LENGTH {
        default_flen
    } else {
        field_type.flen()
    };
    let decimal = if field_type.decimal() == UNSPECIFIED_LENGTH {
        default_decimal
    } else {
        field_type.decimal()
    };
    let mut cells = TypeCells {
        char_max: Datum::Null,
        char_octet: Datum::Null,
        numeric_precision: Datum::Null,
        numeric_scale: Datum::Null,
        datetime_precision: Datum::Null,
    };
    let character_lengths = |length: i64| {
        (
            Datum::Int(length),
            Datum::Int(length.saturating_mul(field_type.charset().maxlen())),
        )
    };
    match code {
        FieldTypeCode::Set => {
            let elems = field_type.elems().snapshot();
            let mut length = elems.iter().map(|elem| elem.len() as i64).sum::<i64>();
            if !elems.is_empty() {
                length += elems.len() as i64 - 1;
            }
            (cells.char_max, cells.char_octet) = character_lengths(length);
        }
        FieldTypeCode::Enum => {
            let length = field_type
                .elems()
                .snapshot()
                .iter()
                .map(|elem| elem.len() as i64)
                .max()
                .unwrap_or(0);
            (cells.char_max, cells.char_octet) = character_lengths(length);
        }
        _ if code.is_string() => {
            (cells.char_max, cells.char_octet) = character_lengths(flen);
        }
        _ if code.is_type_fractionable() => cells.datetime_precision = Datum::Int(decimal),
        _ if code.is_type_numeric() => {
            cells.numeric_precision = Datum::Int(get_numeric_precision(field_type, flen));
            // FLOAT and DOUBLE report no scale when none was written.
            if !matches!(code, FieldTypeCode::Float | FieldTypeCode::Double)
                || decimal != UNSPECIFIED_LENGTH
            {
                cells.numeric_scale = Datum::Int(decimal);
            }
        }
        FieldTypeCode::Null => {
            cells.char_max = Datum::Int(0);
            cells.char_octet = Datum::Int(0);
        }
        _ => {}
    }
    cells
}

/// Go `DATA_TYPE`: the bare type name, `types.TypeToStrWithSubtype` of the column's code
/// and charset -- no display width, and no `(`-truncation of the printed type
/// to fake one.
///
/// Go remaps `TypeVarString` to `TypeVarchar` for THIS cell alone; the
/// `COLUMN_TYPE` cell beside it keeps the un-remapped spelling, which is why a
/// view column can read `varchar` here and `var_string(32)` there.
fn data_type_of(field_type: &FieldType) -> String {
    let code = match field_type.code() {
        FieldTypeCode::VarString => FieldTypeCode::Varchar,
        code => code,
    };
    tidb_datatype::type_to_str_with_subtype(code, field_type.charset_name(), field_type.geometry_type()).to_owned()
}

/// Go `getNumericPrecision`. `flen` is the caller's length with the type's
/// default already substituted, which is what makes an unwritten `DECIMAL`
/// report 10 and a `DECIMAL(20,4)` report 20.
///
/// MEDIUMINT and BIGINT report a WIDER precision when unsigned; the MEDIUMINT
/// pair is MySQL bug 69042, which TiDB reproduces deliberately.
fn get_numeric_precision(field_type: &FieldType, flen: i64) -> i64 {
    match field_type.code() {
        FieldTypeCode::Tiny => 3,
        FieldTypeCode::Short => 5,
        FieldTypeCode::Int24 => {
            if field_type.is_unsigned() {
                8
            } else {
                7
            }
        }
        FieldTypeCode::Long => 10,
        FieldTypeCode::LongLong => {
            if field_type.is_unsigned() {
                20
            } else {
                19
            }
        }
        FieldTypeCode::Bit
        | FieldTypeCode::Float
        | FieldTypeCode::Double
        | FieldTypeCode::NewDecimal => flen,
        _ => 0,
    }
}

/// Go `setDataFromCharacterSets` (`infoschema_reader.go:1804`) over
/// `charset.CharacterSetInfos`, name-sorted as `GetSupportedCharsets` sorts.
fn set_data_from_character_sets() -> Vec<Vec<Datum>> {
    const CHARSETS: &[(&str, &str, i64)] = &[
        ("ascii", "US ASCII", 1),
        ("binary", "binary", 1),
        ("gb18030", "China National Standard GB18030", 4),
        ("gbk", "Chinese Internal Code Specification", 2),
        ("latin1", "Latin1", 1),
        ("utf8", "UTF-8 Unicode", 3),
        ("utf8mb4", "UTF-8 Unicode", 4),
    ];
    CHARSETS
        .iter()
        .map(|&(name, desc, maxlen)| {
            // The default collation comes from the registry, which carries
            // Go's `switchDefaultCollation` state — the same source `SHOW
            // CHARACTER SET` reads, so the two can never disagree again.
            let collation = tidb_charset::Charset::from_name(name)
                .map(|charset| charset.default_collation().name())
                .unwrap_or_default();
            vec![text(name), text(collation), text(desc), Datum::Int(maxlen)]
        })
        .collect()
}

/// Go `memtableRetriever.setDataFromEngines`.
pub(crate) fn engines_rows() -> Vec<Vec<Datum>> {
    // go `setDataForEngines`: the single InnoDB engine row this tier serves.
    vec![vec![
        text("InnoDB"),
        text("DEFAULT"),
        text("Supports transactions, row-level locking, and foreign keys"),
        text("YES"),
        text("YES"),
        text("YES"),
    ]]
}

/// No triggers exist in this tier: the table serves its schema with zero
/// rows, exactly as go's empty `infoschema.readerBuilder` result does.
fn triggers_rows() -> Vec<Vec<Datum>> {
    Vec::new()
}

/// No stored routines exist in this tier.
fn routines_rows() -> Vec<Vec<Datum>> {
    Vec::new()
}

/// No events exist in this tier.
fn events_rows() -> Vec<Vec<Datum>> {
    Vec::new()
}

/// Go `memtableRetriever.setDataFromIndexes`.
fn set_data_from_indexes(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        set_data_from_index(schema.original(), &table.read(), &mut rows);
    }
    Ok(rows)
}

/// Go `memtableRetriever.setDataFromIndex`: a common handle's primary key is
/// the clustered index, and `PREDICATE` a partial index's condition.
fn set_data_from_index(schema: &str, table: &TableInfo, rows: &mut Vec<Vec<Datum>>) {
    let table_name = table.name.original();
    if table.pk_is_handle {
        if let Some(column) = table.get_pk_col_info() {
            rows.push(vec![
                text(schema),
                text(table_name),
                Datum::Int(0),
                text("PRIMARY"),
                Datum::Int(1),
                text(column.read().name.original()),
                Datum::Null,
                text(""),
                Datum::Null,
                Datum::Int(0),
                text("YES"),
                text("YES"),
                Datum::Int(0),
                Datum::Null,
            ]);
        }
    }
    let columns: Vec<_> = table.columns.iter_deref().collect();
    for index in table.indices.iter_deref() {
        let index = index.read();
        if index.state != SchemaState::PUBLIC {
            continue;
        }
        let clustered = table.is_common_handle && index.primary;
        for (key, sequence) in index.columns.iter_deref().zip(1..) {
            let key = key.read();
            let (column_name, expression) = key_part_cells(&columns[key.offset as usize].read());
            rows.push(vec![
                text(schema),
                text(table_name),
                Datum::Int(i64::from(!index.unique)),
                text(index.name.original()),
                Datum::Int(sequence),
                column_name,
                sub_part(key.length),
                text(&index.comment),
                expression,
                Datum::Int(index.id),
                text(if index.invisible { "NO" } else { "YES" }),
                text(if clustered { "YES" } else { "NO" }),
                Datum::Int(i64::from(index.global)),
                if index.condition_expr_string.is_empty() { Datum::Null } else { text(&index.condition_expr_string) },
            ]);
        }
    }
}

/// Go `memtableRetriever.setDataForMetricTables`: one row per metric table,
/// sorted by name, with the labels comma-joined.
fn set_data_for_metric_tables() -> Vec<Vec<Datum>> {
    tidb_infoschema::metric_table_def::METRIC_TABLE_MAP
        .iter()
        .map(|(name, def)| {
            vec![
                Datum::Bytes(name.as_bytes().to_vec()),
                Datum::Bytes(def.prom_ql.as_bytes().to_vec()),
                Datum::Bytes(def.labels.join(",").into_bytes()),
                Datum::Real(def.quantile),
                Datum::Bytes(def.comment.as_bytes().to_vec()),
            ]
        })
        .collect()
}

fn parameters_rows() -> Vec<Vec<Datum>> {
    Vec::new()
}

fn plugins_rows() -> Vec<Vec<Datum>> {
    Vec::new()
}

/// Go `memtableRetriever.setDataFromSequences`: the sequences' definitions,
/// never the allocators' state.
fn set_data_from_sequences(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        let table = table.read();
        let Some(sequence) = &table.sequence else { continue };
        let sequence = sequence.read();
        rows.push(vec![
            text(CATALOG),
            text(schema.original()),
            text(table.name.original()),
            Datum::Int(i64::from(sequence.cache)),
            Datum::Int(sequence.cache_value),
            Datum::Int(i64::from(sequence.cycle)),
            Datum::Int(sequence.increment),
            Datum::Int(sequence.max_value),
            Datum::Int(sequence.min_value),
            Datum::Int(sequence.start),
            text(&sequence.comment),
        ]);
    }
    Ok(rows)
}

/// Go `tiflashTargetTableName`: the TiFlash system table each table reads.
fn tiflash_target_table_name(table: &str) -> Option<&'static str> {
    match table.go_to_lower().as_str() {
        "tiflash_tables" => Some("dt_tables"),
        "tiflash_segments" => Some("dt_segments"),
        "tiflash_indexes" => Some("dt_local_indexes"),
        _ => None,
    }
}

/// Go `fmt.Sprint` of one `encoding/json`-decoded value (`[]any` element):
/// numbers are float64 printed `%v`.
fn go_sprint_json(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "<nil>".to_owned(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Number(number) => tidb_go_strconv::format_float(
            number.as_f64().unwrap_or_default(),
            b'g',
            -1,
            64,
        ),
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Array(values) => format!(
            "[{}]",
            values.iter().map(go_sprint_json).collect::<Vec<_>>().join(" ")
        ),
        // Go prints a map with its keys sorted.
        serde_json::Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            format!(
                "map[{}]",
                entries
                    .iter()
                    .map(|(key, value)| format!("{key}:{}", go_sprint_json(value)))
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        }
    }
}

/// Go `escapeTiFlashStringLiteral`: `value` as a SQL string literal for a query
/// sent to TiFlash. TiFlash's parser does not know MySQL's `\Z` for ASCII SUB
/// (0x1a) and reads it as a `Z`, so that escape is written `\x1a`.
fn escape_tiflash_string_literal(value: &str) -> String {
    let escaped = tidb_sqlescape::must_escape_sql_text("%?", &[tidb_sqlescape::SqlArg::string(value.as_bytes())]);
    if !value.contains('\x1a') {
        return escaped;
    }
    let mut out = String::with_capacity(escaped.len() + 2);
    let mut chars = escaped.chars();
    while let Some(c) = chars.next() {
        match (c, if c == '\\' { chars.next() } else { None }) {
            (_, Some('Z')) => out.push_str("\\x1a"),
            (_, Some(next)) => out.extend(['\\', next]),
            (_, None) => out.push(c),
        }
    }
    out
}

/// Go `escapeTiFlashStringList`.
fn escape_tiflash_string_list(values: &std::collections::BTreeSet<String>) -> String {
    values.iter().map(|value| escape_tiflash_string_literal(value)).collect::<Vec<_>>().join(",")
}

/// Go `TiFlashSystemTableRetriever.retrieve` over every selected instance:
/// `initialize` lists the TiFlash stores (`GetStoreServerInfo`, filtered by
/// the extractor's `TiFlashInstances`) and `dataForTiFlashSystemTables` pages
/// each store's system table by `LIMIT rowIdx, 1024`. Values are set on the
/// pruned `output_columns` as Go's are -- the instance on the last one -- and
/// returned at their positions in the table's full rows.
#[allow(clippy::too_many_arguments)]
pub(crate) fn tiflash_system_table_rows(
    table_name: &str,
    output_columns: &[String],
    extractor: &tidb_planner::memtable_predicate_extractor::TiFlashSystemTableExtractor,
    stores: &[tidb_domain::cluster_topology::ClusterServer],
    client: Option<&dyn tidb_kv::tiflash_client::TiFlashClient>,
    catalog: &SessionExtendedInfoSchema,
) -> Result<Vec<Vec<Datum>>, crate::DriverError> {
    use crate::mem_table::MAX_COUNT;
    if extractor.skip_request {
        return Ok(Vec::new());
    }
    let columns = tidb_infoschema::infoschema_meta::table_schema(table_name).unwrap_or_default();
    let output: Vec<(usize, &FieldType)> = output_columns
        .iter()
        .filter_map(|name| {
            columns
                .iter()
                .position(|(column, _)| column.eq_ignore_ascii_case(name))
                .map(|index| (index, &columns[index].1))
        })
        .collect();
    let mut instance_ids = Vec::new();
    for info in stores {
        if info.server_type != "tiflash" {
            continue;
        }
        if !extractor.tiflash_instances.is_empty() && !extractor.tiflash_instances.contains(&info.address) {
            continue;
        }
        if info.status_address.split(':').count() != 2 {
            return Err(crate::DriverError::unsupported(format!(
                "node status addr: {} format illegal",
                info.status_address
            )));
        }
        instance_ids.push(info.address.clone());
    }
    if instance_ids.is_empty() || output.is_empty() {
        return Ok(Vec::new());
    }
    let client = client.ok_or_else(|| {
        crate::DriverError::unsupported("Get tiflash system tables can only run with tikv compatible storage")
    })?;
    let target_table = tiflash_target_table_name(table_name).unwrap_or_default();
    let mut filters = Vec::new();
    // Add filter for keyspace_id if tidb is running in the keyspace mode.
    if !tidb_keyspace::is_keyspace_name_empty(&tidb_keyspace::get_keyspace_name_by_settings()) {
        filters.push(format!("keyspace_id={}", client.keyspace_id()));
    }
    if !extractor.tidb_databases.is_empty() {
        filters.push(format!("tidb_database IN ({})", escape_tiflash_string_list(&extractor.tidb_databases)));
    }
    if !extractor.tidb_tables.is_empty() {
        filters.push(format!("tidb_table IN ({})", escape_tiflash_string_list(&extractor.tidb_tables)));
    }
    let mut base_sql = format!("SELECT * FROM system.{target_table}");
    if !filters.is_empty() {
        base_sql = format!("{base_sql} WHERE {}", filters.join(" AND "));
    }
    // Go `outputColIndexMap`: lower-cased output column name -> output index.
    let output_index: std::collections::HashMap<String, usize> = output
        .iter()
        .enumerate()
        .map(|(output_index, (index, _))| (columns[*index].0.go_to_lower(), output_index))
        .collect();
    let lookup = |name: &str| output_index.get(name).copied().unwrap_or(0);
    let mut full_rows = Vec::new();
    for instance_id in &instance_ids {
        let mut row_idx = 0usize;
        loop {
            let sql = format!("{base_sql} LIMIT {row_idx}, {MAX_COUNT}");
            // Go's 5 minutes per-request timeout.
            let data = client
                .get_tiflash_system_table(instance_id, &sql, std::time::Duration::from_secs(5 * 60))
                .map_err(crate::DriverError::unsupported)?;
            let result: serde_json::Value = serde_json::from_slice(&data).map_err(|error| {
                crate::DriverError::unsupported(format!("Failed to decode JSON from TiFlash: {error}"))
            })?;
            let meta = result.get("meta").and_then(serde_json::Value::as_array).cloned().unwrap_or_default();
            let data_rows = result.get("data").and_then(serde_json::Value::as_array).cloned().unwrap_or_default();
            // Go `tiflashColIndexMap`: TiFlash column index -> output index.
            let tiflash_col_index: std::collections::HashMap<usize, usize> = meta
                .iter()
                .enumerate()
                .filter_map(|(tiflash_index, column)| {
                    let name = column.get("name").and_then(serde_json::Value::as_str).unwrap_or_default();
                    output_index.get(&name.to_lowercase()).map(|output| (tiflash_index, *output))
                })
                .collect();
            let mut output_rows = Vec::with_capacity(data_rows.len());
            for row_fields in &data_rows {
                let Some(row_fields) = row_fields.as_array().filter(|fields| !fields.is_empty()) else {
                    continue;
                };
                let mut output_row = vec![Datum::Null; output.len()];
                for (tiflash_index, field_value) in row_fields.iter().enumerate() {
                    let Some(&output_idx) = tiflash_col_index.get(&tiflash_index) else {
                        continue;
                    };
                    if field_value.is_null() {
                        continue;
                    }
                    let value = go_sprint_json(field_value);
                    let column = output[output_idx].1;
                    output_row[output_idx] = match column.code() {
                        FieldTypeCode::Varchar => text(&value),
                        FieldTypeCode::LongLong => Datum::Int(
                            tidb_go_strconv::parse_int(&value, 10, 64)
                                .map_err(|(_, error)| crate::DriverError::unsupported(error.to_string()))?,
                        ),
                        FieldTypeCode::Double => Datum::Real(
                            tidb_go_strconv::parse_float(&value)
                                .map_err(|(_, error)| crate::DriverError::unsupported(error.to_string()))?,
                        ),
                        _ => {
                            return Err(crate::DriverError::unsupported(format!(
                                "Meet column of unknown type {}",
                                columns[output[output_idx].0].0
                            )))
                        }
                    };
                }
                let last = output_row.len() - 1;
                output_row[last] = text(instance_id);
                // For TIFLASH_INDEXES, the column and index names come from
                // the TableInfo.
                if table_name.go_lower_eq("tiflash_indexes") {
                    let int_of = |datum: &Datum| match datum {
                        Datum::Int(value) => Some(*value),
                        _ => None,
                    };
                    let mut logical_table_id = int_of(&output_row[lookup("table_id")]).unwrap_or(0);
                    if let Some(belonging) = int_of(&output_row[lookup("belonging_table_id")]) {
                        if belonging != -1 && belonging != 0 {
                            logical_table_id = belonging;
                        }
                    }
                    if let Some((_, table)) = catalog.table_by_id(logical_table_id) {
                        let table_info = table.meta();
                        let table_info = table_info.read();
                        let column_id = int_of(&output_row[lookup("column_id")]).unwrap_or(0);
                        output_row[lookup("column_name")] = text(&table_info.find_column_name_by_id(column_id));
                        let index_id = int_of(&output_row[lookup("index_id")]).unwrap_or(0);
                        output_row[lookup("index_name")] = text(&table_info.find_index_name_by_id(index_id));
                    }
                }
                output_rows.push(output_row);
            }
            let fetched = output_rows.len();
            for output_row in output_rows {
                let mut full = vec![Datum::Null; columns.len()];
                for ((index, _), value) in output.iter().zip(output_row) {
                    full[*index] = value;
                }
                full_rows.push(full);
            }
            row_idx += fetched;
            if fetched < MAX_COUNT {
                break;
            }
        }
    }
    Ok(full_rows)
}

/// Go `memtableRetriever.setDataFromResourceGroups` over the groups the
/// resource manager holds -- for this tier, the catalog's, as `onCreate`/
/// `onAlterResourceGroup` register them (`NewGroupFromOptions`' shape).
fn set_data_from_resource_groups(catalog: &crate::SessionExtendedInfoSchema) -> Vec<Vec<Datum>> {
    let mut groups: Vec<_> = catalog.resource_groups().collect();
    groups.sort_by(|left, right| left.name.lowercase().cmp(right.name.lowercase()));
    groups.into_iter().map(resource_group_row).collect()
}

fn resource_group_row(group: &tidb_model::ResourceGroupInfo) -> Vec<Datum> {
    let name = text(group.name.original());
    let Some(settings) = group
        .settings
        .as_deref()
        .filter(|settings| settings.ru_rate > 0)
    else {
        // Not RU mode.
        return vec![
            name,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
        ];
    };
    let duration = |ms: i64| tidb_config_configtypes::format_go_duration(ms * 1_000_000);
    let mut query_limit = String::new();
    if let Some(runaway) = &settings.runaway {
        let runaway = runaway.read();
        let mut rules = Vec::new();
        if runaway.exec_elapsed_time_ms > 0 {
            rules.push(format!(
                "EXEC_ELAPSED='{}'",
                duration(runaway.exec_elapsed_time_ms as i64)
            ));
        }
        if runaway.processed_keys > 0 {
            rules.push(format!("PROCESSED_KEYS={}", runaway.processed_keys));
        }
        if runaway.request_unit > 0 {
            rules.push(format!("RU={}", runaway.request_unit));
        }
        query_limit = rules.join(", ");
        use tidb_ast::RunawayActionType as Action;
        match runaway.action {
            Action::DRY_RUN | Action::COOLDOWN | Action::KILL => {
                query_limit.push_str(&format!(", ACTION={}", runaway.action.sql()));
            }
            Action::SWITCH_GROUP => query_limit.push_str(&format!(
                ", ACTION={}({})",
                runaway.action.sql(),
                runaway.switch_group_name
            )),
            _ => {}
        }
        // `NewGroupFromOptions` keeps a watch only for a watch type.
        if runaway.watch_type != tidb_ast::RunawayWatchType::NONE {
            if runaway.watch_duration_ms > 0 {
                query_limit.push_str(&format!(
                    ", WATCH={} DURATION='{}'",
                    runaway.watch_type.sql(),
                    duration(runaway.watch_duration_ms)
                ));
            } else {
                query_limit.push_str(&format!(
                    ", WATCH={} DURATION=UNLIMITED",
                    runaway.watch_type.sql()
                ));
            }
        }
    }
    let mut background = Vec::new();
    if let Some(settings) = &settings.background {
        let settings = settings.read();
        if let Some(job_types) = settings
            .job_types
            .as_ref()
            .filter(|types| !types.is_empty())
        {
            background.push(format!("TASK_TYPES='{}'", job_types.join(",")));
        }
        if settings.resource_util_limit > 0 {
            background.push(format!(
                "UTILIZATION_LIMIT={}",
                settings.resource_util_limit
            ));
        }
    }
    let background = background.join(", ");
    let optional = |value: String| {
        if value.is_empty() {
            Datum::Null
        } else {
            text(&value)
        }
    };
    vec![
        name,
        text(&if settings.ru_rate == i64::from(i32::MAX) as u64 {
            "UNLIMITED".to_owned()
        } else {
            settings.ru_rate.to_string()
        }),
        text(tidb_ast::priority_value_to_name(settings.priority)),
        text(match settings.burst_limit {
            -1 => "UNLIMITED",
            -2 => "MODERATED",
            _ => "OFF",
        }),
        optional(query_limit),
        optional(background),
    ]
}

/// Go `setDataFromCollations` (`infoschema_reader.go:1815`): IS_COMPILED is
/// the fixed "Yes"; IS_DEFAULT is empty rather than "No" for a non-default
/// collation — Go's own spelling.
fn set_data_from_collations() -> Vec<Vec<Datum>> {
    tidb_datatype::supported_collations()
        .iter()
        .map(|c| {
            vec![
                text(&c.name),
                text(&c.charset_name),
                Datum::Int(i64::from(c.id)),
                text(if c.is_default { "Yes" } else { "" }),
                text("Yes"),
                Datum::Int(c.sortlen as i64),
                text(&c.pad_attribute),
            ]
        })
        .collect()
}

/// A `DATETIME` cell for a unix timestamp, in the node's own clock -- Go's
/// `types.NewTime(types.FromGoTime(time.Unix(ts, 0)), mysql.TypeDatetime, 0)`.
pub fn unix_time_datum(unix_seconds: i64) -> Datum {
    use chrono::TimeZone;
    chrono::Local
        .timestamp_opt(unix_seconds, 0)
        .single()
        .map_or(Datum::Null, datetime_datum)
}


#[cfg(test)]
mod tiflash_system_table_tests {
    use super::*;
    use tidb_goruntime::sync::Mutex;
    use tidb_domain::cluster_topology::ClusterServer;
    use tidb_planner::memtable_predicate_extractor::TiFlashSystemTableExtractor;

    /// A TiFlash store client answering each request from `answer`, keeping
    /// the requests it was sent.
    struct FakeTiFlash {
        sent: Mutex<Vec<(String, String)>>,
        answer: Box<dyn Fn(&str, &str) -> serde_json::Value + Send + Sync>,
    }

    impl tidb_kv::tiflash_client::TiFlashClient for FakeTiFlash {
        fn get_tiflash_system_table(&self, address: &str, sql: &str, _timeout: std::time::Duration) -> Result<Vec<u8>, String> {
            self.sent.lock().unwrap().push((address.to_owned(), sql.to_owned()));
            Ok(serde_json::to_vec(&(self.answer)(address, sql)).unwrap())
        }

        fn compact(
            &self,
            _ctx: &tidb_gocontext::Context,
            _address: &str,
            _request: tikv_client::proto::kvrpcpb::CompactRequest,
            _timeout: std::time::Duration,
        ) -> Result<tikv_client::proto::kvrpcpb::CompactResponse, tikv_client::Error> {
            unreachable!("a system table reads")
        }

        fn keyspace_id(&self) -> u32 {
            7
        }
    }

    fn store(server_type: &str, address: &str) -> ClusterServer {
        ClusterServer {
            server_type: server_type.to_owned(),
            address: address.to_owned(),
            status_address: format!("{}:20292", address.split(':').next().unwrap()),
            ..ClusterServer::default()
        }
    }

    fn names(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|column| (*column).to_owned()).collect()
    }

    /// Go `TiFlashSystemTableRetriever`: each TiFlash store (a write node
    /// too, never TiKV) is paged by `LIMIT rowIdx, 1024`; TiFlash's columns
    /// map onto the pruned output columns by name, JSON numbers print as
    /// Go's `%v` of a float64, and the instance lands on the last output
    /// column.
    #[test]
    fn tiflash_system_tables_page_each_tiflash_store_like_go() {
        let catalog = tidb_infoschema_perfschema::mock_catalog();
        let client = FakeTiFlash {
            sent: Mutex::new(Vec::new()),
            answer: Box::new(|address, sql| {
                let rows = if address == "tf1:3930" && sql.ends_with("LIMIT 0, 1024") { 1024 } else { 1 };
                serde_json::json!({
                    "meta": [{"name": "tidb_database"}, {"name": "unknown"}, {"name": "TABLE_ID"}, {"name": "delta_rate_rows"}],
                    "data": (0..rows).map(|i| serde_json::json!(["test", 7, i.to_string(), 1000000])).collect::<Vec<_>>(),
                })
            }),
        };
        let stores = [store("tikv", "kv:20160"), store("tiflash", "tf1:3930"), store("tiflash", "tf2:3930")];
        let mut extractor = TiFlashSystemTableExtractor::default();
        extractor.tidb_databases.insert("test".to_owned());
        let read = |columns: &[&str], extractor: &TiFlashSystemTableExtractor| {
            tiflash_system_table_rows("TIFLASH_TABLES", &names(columns), extractor, &stores, Some(&client), &catalog)
        };
        let columns = tidb_infoschema::infoschema_meta::table_schema("TIFLASH_TABLES").unwrap();
        let at = |name: &str| columns.iter().position(|(column, _)| column == name).unwrap();
        let rows = read(&["TIDB_DATABASE", "TABLE_ID", "DELTA_RATE_ROWS", "TIFLASH_INSTANCE"], &extractor).unwrap();
        assert_eq!(rows.len(), 1026);
        assert_eq!(rows[1023][at("TABLE_ID")], Datum::Int(1023));
        assert_eq!(rows[0][at("TIDB_DATABASE")], text("test"));
        assert_eq!(rows[0][at("DELTA_RATE_ROWS")], Datum::Real(1e6));
        assert_eq!(rows[1024][at("TIFLASH_INSTANCE")], text("tf1:3930"));
        assert_eq!(rows[1025][at("TIFLASH_INSTANCE")], text("tf2:3930"));
        let sent: Vec<_> = client.sent.lock().unwrap().drain(..).collect();
        let keyspace = if tidb_config_kerneltype::is_next_gen() { "keyspace_id=7 AND " } else { "" };
        let base = format!("SELECT * FROM system.dt_tables WHERE {keyspace}tidb_database IN ('test')");
        assert_eq!(
            sent,
            [
                ("tf1:3930".to_owned(), format!("{base} LIMIT 0, 1024")),
                ("tf1:3930".to_owned(), format!("{base} LIMIT 1024, 1024")),
                ("tf2:3930".to_owned(), format!("{base} LIMIT 0, 1024")),
            ]
        );
        // Go sets the instance on the last OUTPUT column, whatever it is.
        let mut only = TiFlashSystemTableExtractor::default();
        only.tiflash_instances.insert("tf2:3930".to_owned());
        let rows = read(&["TIDB_DATABASE", "TIDB_TABLE"], &only).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][at("TIDB_TABLE")], text("tf2:3930"));
        // A JSON number for a BIGINT prints `1e+06`, which ParseInt refuses.
        let error = tiflash_system_table_rows(
            "TIFLASH_TABLES",
            &names(&["TABLE_ID", "TIFLASH_INSTANCE"]),
            &only,
            &stores,
            Some(&FakeTiFlash {
                sent: Mutex::new(Vec::new()),
                answer: Box::new(|_, _| serde_json::json!({"meta": [{"name": "table_id"}], "data": [[1000000]]})),
            }),
            &catalog,
        )
        .unwrap_err();
        assert!(error.to_string().contains("strconv.ParseInt: parsing \"1e+06\": invalid syntax"), "{error}");
    }

    /// Go `TestTiFlashSystemTableQueryEscaping`: the names of the predicates
    /// stay string literals in the query TiFlash runs.
    #[test]
    fn test_tiflash_system_table_query_escaping() {
        let client = FakeTiFlash {
            sent: Mutex::new(Vec::new()),
            answer: Box::new(|_, _| serde_json::json!({"meta": [], "data": []})),
        };
        let mut extractor = TiFlashSystemTableExtractor::default();
        extractor.tidb_databases.insert("test'\x1a or 1=1 -- ".to_owned());
        extractor.tidb_tables.insert("t'\x1a or 1=1 -- ".to_owned());
        extractor.tidb_tables.insert("a\\Z\"b".to_owned());
        let rows = tiflash_system_table_rows(
            "TIFLASH_TABLES",
            &names(&["TIDB_DATABASE"]),
            &extractor,
            &[store("tiflash", "tf1:3930")],
            Some(&client),
            &tidb_infoschema_perfschema::mock_catalog(),
        )
        .unwrap();
        assert!(rows.is_empty());
        let keyspace = if tidb_config_kerneltype::is_next_gen() { "keyspace_id=7 AND " } else { "" };
        assert_eq!(
            client.sent.lock().unwrap()[0].1,
            format!(
                "SELECT * FROM system.dt_tables WHERE {keyspace}tidb_database IN ('test\\'\\x1a or 1=1 -- ') \
                 AND tidb_table IN ('a\\\\Z\\\"b','t\\'\\x1a or 1=1 -- ') LIMIT 0, 1024"
            )
        );
    }

    /// Go's TIFLASH_INDEXES names its column and index from the TableInfo of
    /// `table_id`. The table has no `BELONGING_TABLE_ID` column, so Go's
    /// lookup of it reads output column 0 and never overrides the id.
    #[test]
    fn tiflash_indexes_take_their_names_from_the_table_info() {
        let mut catalog = tidb_infoschema_perfschema::mock_catalog();
        crate::run_create_table_on("create table t (a int, b int, index ib(b))", &mut catalog).unwrap();
        let Some(crate::TableEntry::Kv(table)) = catalog.table_in("test", "t") else {
            panic!("fixture table");
        };
        let (table_id, column_id, index_id) = {
            let table = table.meta();
            let table = table.read();
            (table.id, table.columns.get(1).unwrap().read().id, table.indices.get(0).unwrap().read().id)
        };
        let client = FakeTiFlash {
            sent: Mutex::new(Vec::new()),
            answer: Box::new(move |_, _| {
                serde_json::json!({
                    "meta": [{"name": "tidb_database"}, {"name": "table_id"}, {"name": "belonging_table_id"}, {"name": "column_id"}, {"name": "index_id"}],
                    "data": [["test", table_id.to_string(), "999", column_id.to_string(), index_id.to_string()]],
                })
            }),
        };
        let columns = tidb_infoschema::infoschema_meta::table_schema("TIFLASH_INDEXES").unwrap();
        let output: Vec<String> = columns.iter().map(|(name, _)| name.clone()).collect();
        let rows = tiflash_system_table_rows(
            "TIFLASH_INDEXES",
            &output,
            &TiFlashSystemTableExtractor::default(),
            &[store("tiflash", "tf1:3930")],
            Some(&client),
            &catalog,
        )
        .unwrap();
        let at = |name: &str| columns.iter().position(|(column, _)| column == name).unwrap();
        assert_eq!(rows[0][at("COLUMN_NAME")], text("b"));
        assert_eq!(rows[0][at("INDEX_NAME")], text("ib"));
        assert_eq!(rows[0][at("TIFLASH_INSTANCE")], text("tf1:3930"));
    }
}

/// Go `is.TableByID` with `infoschema.SchemaByTable`: a table under its
/// schema's name.
fn table_and_schema_by_id(catalog: &SessionExtendedInfoSchema, table_id: i64) -> Option<SchemaAndTable> {
    let table = catalog.table_info_by_id(table_id)?;
    let schema = catalog.schema_by_table(&table.read())?.read().name.clone();
    Some((schema, table))
}

/// Go `memtableRetriever.setDataFromTiDBMViews`.
fn set_data_from_tidb_mviews(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let mut rows = Vec::new();
    for (schema, table) in list_visible_tables(catalog, visibility, ex, ANY_PRIV)? {
        let table = table.read();
        let Some(mview) = &table.materialized_view else { continue };
        let mview = mview.read();
        rows.push(vec![
            text(CATALOG),
            text(schema.original()),
            Datum::Int(table.id),
            text(table.name.original()),
            text(&mview.sql_content),
            text(&table.comment),
            update_time_datum(table.update_ts, zone),
            text(&mview.refresh_method),
            text(&mview.refresh_start_with),
            text(&mview.refresh_next),
        ]);
    }
    Ok(rows)
}

/// Go `mlogBaseTableInfo`: the base table of a log, its name empty when the
/// table is gone.
struct MLogBaseTableInfo {
    schema: String,
    id: i64,
    name: String,
}

/// Go `newMLogBaseTableInfoFromBaseTable`.
fn new_mlog_base_table_info_from_base_table((schema, table): &SchemaAndTable) -> MLogBaseTableInfo {
    let table = table.read();
    MLogBaseTableInfo {
        schema: schema.original().to_owned(),
        id: table.id,
        name: table.name.original().to_owned(),
    }
}

/// Go `getMLogBaseTableInfo`.
fn get_mlog_base_table_info(catalog: &SessionExtendedInfoSchema, (schema, table): &SchemaAndTable) -> MLogBaseTableInfo {
    let id = table.read().materialized_view_log.as_ref().map_or(0, |info| info.read().base_table_id);
    if let Some(base) = (id != 0).then(|| table_and_schema_by_id(catalog, id)).flatten() {
        return new_mlog_base_table_info_from_base_table(&base);
    }
    MLogBaseTableInfo { schema: schema.original().to_owned(), id, name: String::new() }
}

/// Go `memtableRetriever.setDataFromTiDBMLogs`: a log is shown to a session
/// that may SELECT it or its base table.
fn set_data_from_tidb_mlogs(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let filter_base = ex.has_base_table_predicates();
    let listed: Vec<(SchemaAndTable, MLogBaseTableInfo)> = if filter_base && !ex.has_mlog_predicates() {
        let listed = ex.list_schemas_and_tables_by_base(catalog).map_err(|error| error.to_mysql_error())?;
        listed.into_iter().map(|(mlog, base)| (mlog, new_mlog_base_table_info_from_base_table(&base))).collect()
    } else {
        let listed = ex.list_schemas_and_tables(catalog).map_err(|error| error.to_mysql_error())?;
        listed
            .into_iter()
            .map(|mlog| {
                let base = get_mlog_base_table_info(catalog, &mlog);
                (mlog, base)
            })
            // Go `filterMLogCandidatesByBasePredicates`.
            .filter(|(_, base)| !filter_base || !ex.filter_base_table(&base.schema, &base.name, base.id))
            .collect()
    };
    let mut rows = Vec::new();
    for ((schema, table), base) in listed {
        let table = table.read();
        let Some(mlog) = &table.materialized_view_log else { continue };
        let mlog = mlog.read();
        let need_output = visibility.allows(schema.lowercase(), table.name.lowercase(), PrivMask::Select)
            || (!base.name.is_empty() && visibility.allows(&base.schema.go_to_lower(), &base.name.go_to_lower(), PrivMask::Select));
        if !need_output {
            continue;
        }
        let columns: Vec<&str> = mlog.columns.iter().map(|column| column.original()).collect();
        let purge = |value: &str| {
            if mlog.purge_method.is_empty() && mlog.purge_start_with.is_empty() && mlog.purge_next.is_empty() {
                Datum::Null
            } else {
                text(value)
            }
        };
        rows.push(vec![
            text(CATALOG),
            text(schema.original()),
            Datum::Int(table.id),
            text(table.name.original()),
            text(&columns.join(",")),
            text(CATALOG),
            text(&base.schema),
            Datum::Int(base.id),
            text(&base.name),
            purge(&mlog.purge_method),
            purge(&mlog.purge_start_with),
            purge(&mlog.purge_next),
        ]);
    }
    Ok(rows)
}

/// Go `getBaseTableMLogInfo`: the name of the log `mlog_id`.
fn get_base_table_mlog_name(catalog: &SessionExtendedInfoSchema, mlog_id: i64) -> Option<String> {
    let mlog = catalog.table_info_by_id(mlog_id).filter(|_| mlog_id != 0)?;
    let mlog = mlog.read();
    mlog.materialized_view_log.as_ref().map(|_| mlog.name.original().to_owned())
}

/// Go `getBaseTableMViewDependencies`: the materialized views over a base
/// table, in name order.
fn get_base_table_mview_dependencies(
    catalog: &SessionExtendedInfoSchema,
    base: &tidb_model::table::MaterializedViewBaseInfo,
) -> Vec<SchemaAndTable> {
    let mut seen = std::collections::HashSet::new();
    let mut deps: Vec<SchemaAndTable> = base
        .mview_ids
        .iter()
        .filter(|id| seen.insert(**id))
        .filter_map(|id| table_and_schema_by_id(catalog, *id))
        .filter(|(_, mview)| mview.read().materialized_view.is_some())
        .collect();
    deps.sort_by_cached_key(|(schema, mview)| {
        let mview = mview.read();
        (schema.lowercase().to_owned(), mview.name.lowercase().to_owned(), mview.id)
    });
    deps
}

/// Go `memtableRetriever.setDataFromTiDBTableMViewDependencies`: one row per
/// base table, its log and each dependent view, shown to a session that may
/// SELECT the base table, its log or the view.
fn set_data_from_tidb_table_mview_dependencies(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ex: &InfoSchemaBaseExtractor,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let (by_mlog, by_mview) = (ex.has_mlog_predicates(), ex.has_mview_predicates());
    let listed = match (ex.has_table_predicates(), by_mlog, by_mview) {
        (false, true, _) => ex.list_schemas_and_tables_by_mlog(catalog),
        (false, false, true) => ex.list_schemas_and_tables_by_mview(catalog),
        _ => ex.list_schemas_and_tables(catalog),
    };
    let mut rows = Vec::new();
    for (schema, table) in listed.map_err(|error| error.to_mysql_error())? {
        let table = table.read();
        let Some(base) = &table.materialized_view_base else { continue };
        let base = base.read();
        let Some(mlog_name) = get_base_table_mlog_name(catalog, base.mlog_id) else { continue };
        if by_mlog && ex.filter_mview_dependency_by_mlog_predicates(&mlog_name, base.mlog_id) {
            continue;
        }
        let need_output = visibility.allows(schema.lowercase(), table.name.lowercase(), PrivMask::Select)
            || visibility.allows(schema.lowercase(), &mlog_name.go_to_lower(), PrivMask::Select);
        for (mview_schema, mview) in get_base_table_mview_dependencies(catalog, &base) {
            let mview = mview.read();
            if !need_output && !visibility.allows(mview_schema.lowercase(), mview.name.lowercase(), PrivMask::Select) {
                continue;
            }
            if by_mview && ex.filter_mview_dependency_by_mview_predicates(mview_schema.original(), mview.name.original(), mview.id) {
                continue;
            }
            rows.push(vec![
                text(CATALOG),
                text(schema.original()),
                Datum::Int(table.id),
                text(table.name.original()),
                Datum::Int(base.mlog_id),
                text(&mlog_name),
                text(CATALOG),
                text(mview_schema.original()),
                Datum::Int(mview.id),
                text(mview.name.original()),
            ]);
        }
    }
    Ok(rows)
}

/// Go `dataForAnalyzeStatusHelper`: the thirty newest analyze jobs, of which
/// the viewer sees those of its tables. Invisible rows still occupy the limit.
pub fn data_for_analyze_status_helper(
    ctx: &tidb_gocontext::Context,
    viewer: &crate::memtable_reader::ViewerState,
    session_zone: &tidb_datatype::SessionTimeZone,
    stats_handle: &tidb_stats_handle::StatsHandle,
    catalog: &SessionExtendedInfoSchema,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    const MAX_ANALYZE_JOBS: i64 = 30;
    const SQL: &str = "SELECT table_schema, table_name, partition_name, job_info, processed_rows, CONVERT_TZ(start_time, @@TIME_ZONE, '+00:00'), CONVERT_TZ(end_time, @@TIME_ZONE, '+00:00'), state, fail_reason, instance, process_id FROM mysql.analyze_jobs ORDER BY update_time DESC LIMIT %?";
    let visibility = &viewer.visibility;
    // A session without a domain has no analyze jobs.
    let chunk_rows = if viewer.analyze_stats_handle.is_some() {
        crate::memtable_reader::exec_restricted_sql_over(
            &tidb_gocontext::Context::background(),
            viewer.restricted_sql.as_deref(),
            tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
            SQL,
            &[tidb_sqlescape::SqlArg::Signed(MAX_ANALYZE_JOBS)],
        )?
    } else {
        Vec::new()
    };
    let jobs = chunk_rows.iter().map(|row| AnalyzeStatusJob::from_row(row));
    let display_time = |mut value: tidb_datatype::Time| -> Result<Datum, DriverError> {
        value
            .convert_time_zone(&chrono::Utc, session_zone)
            .map_err(|error| DriverError::unsupported(error.to_string()))?;
        tidb_datatype::Time::new(value.core_time(), tidb_datatype::TimeType::DateTime, 0)
            .map(Datum::Time)
            .map_err(|error| DriverError::unsupported(error.to_string()))
    };
    // Hide the address as TIDB_SERVERS_INFO does. On next-gen it can also be
    // the address of a service node that all keyspaces share.
    let hide_instance = visibility.sem_hides_addresses();
    let mut result_rows = Vec::new();
    for job in jobs {
        // Go asks for `mysql.AllPrivMask`: any effective static table
        // privilege makes the row visible.
        if !visibility.allows(
            &job.table_schema,
            &job.table_name,
            PrivMask::Any,
        ) {
            continue;
        }
        let start_time = job
            .start_time
            .map(display_time)
            .transpose()?
            .unwrap_or(Datum::Null);
        let end_time = job
            .end_time
            .map(display_time)
            .transpose()?
            .unwrap_or(Datum::Null);
        let mut remaining = Datum::Null;
        let mut progress = Datum::Null;
        let mut estimated = Datum::Null;
        if job.state == tidb_stats::ANALYZE_RUNNING
            && !job.job_info.starts_with("merge global stats")
        {
            let Some(start_time) = job.start_time else {
                return Err(DriverError::unsupported("invalid start time"));
            };
            match get_remain_duration_for_analyze_status_helper(
                ctx, viewer, stats_handle, catalog, start_time, &job,
            ) {
                Ok((remaining_duration, percentage, total_cnt)) => {
                    remaining = Datum::new_string_datum(
                        tidb_goruntime::go_duration::format_go_duration(remaining_duration).into_bytes(),
                    );
                    progress = Datum::Real(percentage);
                    estimated = Datum::Int(total_cnt);
                }
                Err(error) => {
                    tidb_logutil::bg_logger()
                        .warn("get remaining duration failed", &[tidb_logutil::zap_error(error.error_string())]);
                    progress = Datum::Real(0.0);
                    estimated = Datum::Int(0);
                }
            }
        }
        result_rows.push(vec![
            Datum::new_string_datum(job.table_schema.into_bytes()),
            Datum::new_string_datum(job.table_name.into_bytes()),
            Datum::new_string_datum(job.partition_name.into_bytes()),
            Datum::new_string_datum(job.job_info.into_bytes()),
            Datum::Int(job.processed_rows),
            start_time,
            end_time,
            Datum::new_string_datum(job.state.into_bytes()),
            job.fail_reason
                .map_or(Datum::Null, |value| Datum::new_string_datum(value.into_bytes())),
            if hide_instance {
                Datum::Null
            } else {
                Datum::new_string_datum(job.instance.into_bytes())
            },
            job.process_id.map_or(Datum::Null, Datum::UInt),
            remaining,
            progress,
            estimated,
        ]);
    }
    Ok(result_rows)
}

/// One persisted row selected for Go's `SHOW ANALYZE STATUS` helper.
#[derive(Clone, Debug, PartialEq)]
struct AnalyzeStatusJob {
    /// `table_schema`.
    table_schema: String,
    /// `table_name`.
    table_name: String,
    /// `partition_name`.
    partition_name: String,
    /// `job_info`.
    job_info: String,
    /// `processed_rows`.
    processed_rows: i64,
    /// UTC `start_time`, if the job has started.
    start_time: Option<tidb_datatype::Time>,
    /// UTC `end_time`, if the job has finished.
    end_time: Option<tidb_datatype::Time>,
    /// The analyze-job state label.
    state: String,
    /// A terminal failure diagnostic.
    fail_reason: Option<String>,
    /// TiDB instance address.
    instance: String,
    /// The owning connection while the job is active.
    process_id: Option<u64>,
}

impl AnalyzeStatusJob {
    fn from_row(row: &[Datum]) -> Self {
        let text = |index: usize| {
            row[index].as_raw_bytes().map(|bytes| String::from_utf8_lossy(bytes).into_owned()).unwrap_or_default()
        };
        let time = |index: usize| match &row[index] {
            Datum::Time(value) => Some(*value),
            _ => None,
        };
        Self {
            table_schema: text(0),
            table_name: text(1),
            partition_name: text(2),
            job_info: text(3),
            processed_rows: row[4].get_int64(),
            start_time: time(5),
            end_time: time(6),
            state: match &row[7] {
                Datum::Enum(value, _) => value.name().to_utf8_lossy_go(),
                _ => String::new(),
            },
            fail_reason: (!row[8].is_null()).then(|| text(8)),
            instance: text(9),
            process_id: (!row[10].is_null()).then(|| row[10].get_int64() as u64),
        }
    }
}

/// Go `getRemainDurationForAnalyzeStatusHelper`: a running job's remaining
/// time, its progress and the table's estimated row count.
fn get_remain_duration_for_analyze_status_helper(
    ctx: &tidb_gocontext::Context,
    viewer: &crate::memtable_reader::ViewerState,
    stats_handle: &tidb_stats_handle::StatsHandle,
    catalog: &SessionExtendedInfoSchema,
    start_time_utc: tidb_datatype::Time,
    job: &AnalyzeStatusJob,
) -> Result<(i64, f64, i64), DriverError> {
    let start = start_time_utc
        .core_time()
        .to_datetime(&chrono::Utc)
        .map_err(|error| DriverError::unsupported(error.to_string()))?;
    let duration = chrono::Utc::now().signed_duration_since(start);
    let table = catalog.base_table_by_name(&job.table_schema, &job.table_name)?;
    let tid = if job.partition_name.is_empty() {
        table.table_id()
    } else {
        table
            .read_meta()
            .get_partition_info()
            .map_or(0, |partition_info| partition_info.read().get_partition_id_by_name(&job.partition_name))
    };
    let mut total_cnt = catalog
        .table_statistics_in(stats_handle, tid)
        .map_or(0, |statistics| statistics.hist_coll.realtime_count);
    if (tid > 0 && total_cnt == 0) || job.processed_rows > total_cnt {
        total_cnt = match (&viewer.store, &viewer.analyze_stats_handle) {
            (Some(store), Some(handle)) => {
                tidb_pdhelper::GLOBAL_PD_HELPER
                    .get_approximate_table_count_from_storage(
                        ctx,
                        tidb_pdhelper::CountingSession {
                            store: &**store,
                            stats_pool: &*handle.session_pool,
                            snapshot_info_schema: None,
                        },
                        tid,
                        &job.table_schema,
                        &job.table_name,
                        &job.partition_name,
                    )
                    .0 as i64
            }
            _ => 0,
        };
    }
    let (remaining, percentage) = cal_remain_info_for_analyze_status(
        total_cnt,
        job.processed_rows,
        duration.num_nanoseconds().map_or(0.0, |nanoseconds| nanoseconds as f64 / 1e9),
    );
    Ok((remaining, percentage, total_cnt))
}

/// Go `calRemainInfoForAnalyzeStatus`: the remaining time in nanoseconds, a
/// whole number of seconds, and the progress.
fn cal_remain_info_for_analyze_status(total_cnt: i64, mut processed_rows: i64, mut seconds: f64) -> (i64, f64) {
    if total_cnt == 0 {
        return (0, 100.0);
    }
    let remain_line = total_cnt - processed_rows;
    if processed_rows == 0 {
        processed_rows = 1;
    }
    if seconds == 0.0 {
        seconds = 1.0;
    }
    let remaining = remain_line as f64 * seconds / processed_rows as f64;
    ((remaining as i64).wrapping_mul(1_000_000_000), processed_rows as f64 / total_cnt as f64)
}

#[cfg(test)]
mod analyze_status_tests {
    use super::cal_remain_info_for_analyze_status;

    /// The answers of Go's function; a job without processed rows counts one.
    #[test]
    fn the_remaining_time_and_progress_are_calculated_as_in_go() {
        const SECOND: i64 = 1_000_000_000;
        assert_eq!(cal_remain_info_for_analyze_status(100, 10, 60.0), (540 * SECOND, 0.1));
        assert_eq!(cal_remain_info_for_analyze_status(0, 10, 60.0), (0, 100.0));
        assert_eq!(cal_remain_info_for_analyze_status(100, 0, 0.0), (100 * SECOND, 0.01));
    }
}

#[cfg(test)]
mod update_time_tests {
    use super::update_time_datum;
    use tidb_datatype::Datum;

    /// Go `types.FromGoTime` keeps the timestamp's milliseconds in the value;
    /// the column prints none.
    #[test]
    fn the_create_time_keeps_its_milliseconds() {
        let zone = tidb_datatype::SessionTimeZone::utc();
        let Datum::Time(time) = update_time_datum(1_700_000_000_123 << 18, &zone) else { panic!("a time") };
        assert_eq!(time.to_string(), "2023-11-14 22:13:20");
        assert_eq!(time.core_time().microsecond(), 123_000);
    }
}
