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

use tidb_datatype::{
    Datum, FieldType, FieldTypeCode, strict_integer_display_width, UNSPECIFIED_LENGTH,
};
use tidb_privilege::PrivilegeTypeExt;
use tidb_stats_handle::catalog_statistics::CatalogStatistics;
use crate::{DriverError, SessionExtendedInfoSchema, TableCommon, TableEntry};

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
    context: Option<VisibilityContext>,
}

#[derive(Clone)]
struct VisibilityContext {
    registry: tidb_privilege::PrivilegeRegistry,
    user: String,
    host: String,
    active_roles: Vec<tidb_privilege::Account>,
}

impl VisibilityContext {
    fn has_restricted_tables_admin(&self) -> bool {
        self.registry.has_dynamic_priv_with_roles(
            &self.user,
            &self.host,
            &self.active_roles,
            "RESTRICTED_TABLES_ADMIN",
            false,
        )
    }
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

    /// The filter for one authenticated session.
    #[must_use]
    pub fn for_session(
        registry: tidb_privilege::PrivilegeRegistry,
        user: &str,
        host: &str,
        active_roles: &[tidb_privilege::Account],
    ) -> Self {
        Self {
            context: Some(VisibilityContext {
                registry,
                user: user.to_owned(),
                host: host.to_owned(),
                active_roles: active_roles.to_vec(),
            }),
        }
    }

    /// Whether SEM hides the cluster's addresses from the session: it is on,
    /// and the session has no privilege checker or lacks
    /// `RESTRICTED_TABLES_ADMIN`.
    pub(crate) fn sem_hides_addresses(&self) -> bool {
        tidb_sem_compat::is_enabled()
            && !self.context.as_ref().is_some_and(VisibilityContext::has_restricted_tables_admin)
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
        if self.context.is_none() {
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
        let Some(context) = &self.context else {
            return true;
        };
        let has_restricted_tables_admin = context.has_restricted_tables_admin();
        if let Some(verdict) = tidb_privilege::verification::sem_verdict_mask(
            database,
            table,
            mask,
            has_restricted_tables_admin,
        ) {
            return verdict;
        }
        if let Some(verdict) = tidb_privilege::verification::mem_db_verdict_mask(database, mask) {
            return verdict;
        }
        context.registry.has_priv_mask_with_roles(
            &context.user,
            &context.host,
            &context.active_roles,
            database,
            table,
            mask,
        )
    }
}

/// Every `(schema, table)` pair the asking session may see, in catalog order.
///
/// This is the ONE place Go's per-retriever
/// `RequestVerification(schema, table, "", mask)` lands: every retriever that
/// walks tables walks this instead of the catalog, so a new one cannot be
/// written that forgets the check.
fn visible_tables(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    mask: PrivMask,
) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for schema in catalog.database_names() {
        let Some(tables) = catalog.table_names(&schema) else {
            continue;
        };
        for table_name in tables {
            if visibility.allows(&schema, &table_name, mask) {
                pairs.push((schema.clone(), table_name));
            }
        }
    }
    // go's `infoschema.AllSchemas` iteration is alphabetical per schema and
    // the schemas sort case-insensitively (`d10` precedes
    // `INFORMATION_SCHEMA`), so every I_S table listing follows that order
    // rather than the catalog's own insertion order.
    pairs.sort_by(|(left_schema, left_table), (right_schema, right_table)| {
        let schema_order = left_schema.go_to_lower().cmp(&right_schema.go_to_lower());
        schema_order.then_with(|| left_table.go_to_lower().cmp(&right_table.go_to_lower()))
    });
    pairs
}

/// Go `memtableRetriever.setDataFromIndexUsage`: one row for every index of
/// every table visible to the current account, joined with the Domain's
/// node-global usage counters. Integer primary-key handles use synthetic
/// index ID zero because Go does not keep them in `TableInfo.Indices`.
pub fn set_data_from_index_usage(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    collector: &tidb_stats_handle_usage_indexusage::Collector,
) -> Vec<Vec<Datum>> {
    use chrono::{DateTime, Local};
    use tidb_datatype::{from_go_time, Time, TimeType};

    fn usage_row(
        schema: &str,
        table: &str,
        index: &str,
        usage: tidb_stats_handle_usage_indexusage::Sample,
    ) -> Vec<Datum> {
        let last_access = if usage.last_used_at
            == tidb_stats_handle_usage_indexusage::Sample::default().last_used_at
        {
            Datum::Null
        } else {
            let local: DateTime<Local> = usage.last_used_at.with_timezone(&Local);
            let core = from_go_time(local);
            Datum::new_time(
                Time::new(core, TimeType::Timestamp, 0)
                    .expect("fsp 0 is valid for TIDB_INDEX_USAGE timestamps"),
            )
        };
        let mut row = vec![
            text(schema),
            text(table),
            text(index),
            Datum::Int(usage.query_total as i64),
            Datum::Int(usage.kv_req_total as i64),
            Datum::Int(usage.row_access_total as i64),
        ];
        row.extend(
            usage
                .percentage_access
                .into_iter()
                .map(|value| Datum::Int(value as i64)),
        );
        row.push(last_access);
        row
    }

    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        if table.pk_handle_offset().is_some() {
            rows.push(usage_row(
                &schema,
                &table.name(),
                "PRIMARY",
                collector.get_index_usage(table.table_id(), 0),
            ));
        }
        for index in table.indexes() {
            let index_info = index.read();
            // Go prints the lower-case name, but `PRIMARY` for the primary key.
            let index_name = match index_info.name.lowercase() {
                "primary" => "PRIMARY",
                name => name,
            };
            rows.push(usage_row(
                &schema,
                &table.name(),
                index_name,
                collector.get_index_usage(table.table_id(), index.read().id),
            ));
        }
    }
    rows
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

/// The rows of one `information_schema` table, computed from `catalog` and
/// filtered by what `visibility` may see; `None` for a table this module
/// does not answer.
///
/// # Errors
/// `TIFLASH_REPLICA`'s, when the stores cannot be read.
pub fn table_rows(
    name: &str,
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ctx: &crate::StmtContext,
) -> Result<Option<Vec<Vec<Datum>>>, crate::DriverError> {
    if name.go_lower_eq("SCHEMATA") {
        return Ok(Some(schemata_rows(catalog, visibility)));
    }
    if name.go_lower_eq("SCHEMATA_EXTENSIONS") {
        return Ok(Some(schemata_extensions_rows(catalog, visibility)));
    }
    if name.go_lower_eq("TABLES") {
        return Ok(Some(tables_rows(catalog, visibility, ctx)));
    }
    if name.go_lower_eq("PARTITIONS") {
        return Ok(Some(partitions_rows(catalog, visibility)));
    }
    if name.go_lower_eq("VIEWS") {
        return Ok(Some(views_rows(catalog, visibility)));
    }
    if name.go_lower_eq("COLUMNS") {
        return Ok(Some(columns_rows(catalog, visibility, ctx)));
    }
    if name.go_lower_eq("KEY_COLUMN_USAGE") {
        return Ok(Some(key_column_usage_rows(catalog, visibility)));
    }
    if name.go_lower_eq("STATISTICS") {
        return Ok(Some(statistics_rows(catalog, visibility)));
    }
    if name.go_lower_eq("TABLE_CONSTRAINTS") {
        return Ok(Some(table_constraints_rows(catalog, visibility)));
    }
    if name.go_lower_eq("CHECK_CONSTRAINTS") {
        return Ok(Some(check_constraints_rows(catalog, visibility, false)));
    }
    if name.go_lower_eq("TIDB_CHECK_CONSTRAINTS") {
        return Ok(Some(check_constraints_rows(catalog, visibility, true)));
    }
    if name.go_lower_eq("KEYWORDS") {
        return Ok(Some(keywords_rows()));
    }
    if name.go_lower_eq("TIFLASH_REPLICA") {
        return tiflash_replica_rows(catalog, visibility).map(Some);
    }
    if name.go_lower_eq("REFERENTIAL_CONSTRAINTS") {
        return Ok(Some(referential_constraints_rows(catalog, visibility)));
    }
    if name.go_lower_eq("CHARACTER_SETS") {
        return Ok(Some(character_sets_rows()));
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
        return Ok(Some(tidb_indexes_rows(catalog, visibility)));
    }
    if name.go_lower_eq("METRICS_TABLES") {
        return Ok(Some(metrics_tables_rows()));
    }
    if name.go_lower_eq("PARAMETERS") {
        return Ok(Some(parameters_rows()));
    }
    if name.go_lower_eq("PLUGINS") {
        return Ok(Some(plugins_rows()));
    }
    if name.go_lower_eq("SEQUENCES") {
        return Ok(Some(sequences_rows(catalog, visibility)));
    }
    if name.go_lower_eq("RESOURCE_GROUPS") {
        return Ok(Some(resource_groups_rows(catalog)));
    }
    if name.go_lower_eq("COLLATIONS") {
        return Ok(Some(collations_rows()));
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
        return Ok(Some(tidb_mviews_rows(catalog, visibility, &ctx.session_zone())));
    }
    if name.go_lower_eq("TIDB_MLOGS") {
        return Ok(Some(tidb_mlogs_rows(catalog, visibility)));
    }
    if name.go_lower_eq("TIDB_TABLE_MVIEW_DEPENDENCIES") {
        return Ok(Some(tidb_table_mview_dependencies_rows(catalog, visibility)));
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
pub(crate) fn tiflash_replica_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
) -> Result<Vec<Vec<Datum>>, crate::DriverError> {
    use tidb_domain_infosync::tiflash_manager;
    let log_table = |table_id: i64| tidb_log::Field::new("tableID", tidb_log::Value::I64(table_id));
    let mut rows = Vec::new();
    let mut stores = None;
    let mut circuit_breaker_triggered = false;
    for (schema, table_name) in visible_tables(catalog, &SchemaVisibility::unrestricted(), ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        let Some(replica) = table.tiflash_replica() else {
            continue;
        };
        let (tiflash_stores, tikv_stores) = match &stores {
            Some(stores) => stores,
            None => {
                let (tiflash_stores, mut tikv_stores) =
                    tiflash_manager::get_tiflash_progress_stores().map_err(crate::DriverError::unsupported)?;
                if !tidb_config::config_tree::config::get_global_config().cse.is_columnar_store_enabled() {
                    tikv_stores = Vec::new();
                }
                &*stores.insert((std::sync::Arc::new(tiflash_stores), std::sync::Arc::new(tikv_stores)))
            }
        };
        if !visibility.allows(&schema, &table_name, ANY_PRIV) {
            continue;
        }
        // The physical tables: the partitions, or the table itself.
        let partitions = table
            .read_meta()
            .get_partition_info()
            .map(|pi| pi.read().definitions.map_visible(|definition| definition.id))
            .filter(|ids| !ids.is_empty());
        let physical_ids = partitions.unwrap_or_else(|| vec![table.table_id()]);
        let mut progress = 0.0;
        for physical_id in &physical_ids {
            if circuit_breaker_triggered {
                break;
            }
            match tiflash_manager::must_get_tiflash_progress_with_circuit_breaker(
                *physical_id,
                replica.count,
                tiflash_stores,
                tikv_stores,
            ) {
                Ok((physical_progress, triggered)) => {
                    progress += physical_progress;
                    circuit_breaker_triggered = triggered;
                }
                Err(error) => tidb_logutil::bg_logger().error(
                    "dataForTableTiFlashReplica error",
                    &[
                        log_table(table.table_id()),
                        tidb_log::Field::new("partitionID", tidb_log::Value::I64(*physical_id)),
                        tidb_log::Field::new("error", tidb_log::Value::Str(error)),
                    ],
                ),
            }
        }
        if circuit_breaker_triggered {
            tidb_logutil::bg_logger().info(
                "dataForTableTiFlashReplica circuit breaker triggered",
                &[log_table(table.table_id())],
            );
            progress = f64::from(replica.available);
        } else {
            progress /= physical_ids.len() as f64;
        }
        let progress = tidb_datatype::truncate(progress, 2);
        rows.push(vec![
            text(&schema),
            text(&table_name),
            Datum::Int(table.table_id()),
            Datum::Int(replica.count as i64),
            text(
                &replica
                    .location_labels
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            Datum::Int(i64::from(replica.available)),
            Datum::Real(progress),
        ]);
    }
    Ok(rows)
}

/// One row per column of every `PRIMARY KEY` or `UNIQUE` index.
/// Go `keyColumnUsageInTable`: the integer handle (`POSITION_IN_UNIQUE_
/// CONSTRAINT` 1), then every PRIMARY or UNIQUE index's visible key parts
/// (`NULL` position, the primary named `PRIMARY`), then each foreign key's
/// columns with their referenced column.
fn key_column_usage_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        if let Some(offset) = table.pk_handle_offset() {
            rows.push(key_column_usage_row(
                &schema,
                &table_name,
                "PRIMARY",
                &table.columns()[offset].read().name.original(),
                1,
                Datum::Int(1),
                None,
            ));
        }
        for index in table.indexes() {
            let constraint_name = if index.read().primary {
                "PRIMARY".to_owned()
            } else if index.read().unique {
                index.read().name.original().to_owned()
            } else {
                continue;
            };
            for (position, offset) in index.column_offsets.iter().enumerate() {
                if table.is_hidden(*offset) {
                    continue;
                }
                rows.push(key_column_usage_row(
                    &schema,
                    &table_name,
                    &constraint_name,
                    table.columns()[*offset].read().name.original(),
                    (position + 1) as i64,
                    Datum::Null,
                    None,
                ));
            }
        }
for foreign_key in table.read_meta().foreign_keys.iter_deref() {
    let foreign_key = foreign_key.read();
            if foreign_key.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            let ref_cols = foreign_key.ref_cols.snapshot();
            for (position, column_name) in foreign_key.cols.snapshot().iter().enumerate() {
                rows.push(key_column_usage_row(
                    &schema,
                    &table_name,
                    foreign_key.name.original(),
                    column_name.original(),
                    (position + 1) as i64,
                    Datum::Int(1),
                    Some((
                        foreign_key.ref_schema.original(),
                        foreign_key.ref_table.original(),
                        ref_cols.get(position).map_or("", |name| name.original()),
                    )),
                ));
            }
        }
    }
    rows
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

/// Go `setDataForStatisticsInTable`: the integer handle as `PRIMARY`, then
/// one row per key part of every index. An expression key part reads
/// `COLUMN_NAME` `NULL` beside its expression, and a prefix part reports its
/// length in `SUB_PART`.
fn statistics_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        if let Some(offset) = table.pk_handle_offset() {
            rows.push(statistics_row(
                &schema,
                &table_name,
                StatisticsIndex {
                    name: "PRIMARY",
                    unique: true,
                    comment: "",
                    visible: true,
                },
                StatisticsKeyPart {
                    sequence: 1,
                    column_name: &table.columns()[offset].read().name.original(),
                    sub_part: Datum::Null,
                    nullable: false,
                    expression: Datum::Null,
                },
            ));
        }
        for index in table.indexes() {
            for (position, offset) in index.column_offsets.iter().enumerate() {
                let column = &table.columns()[*offset];
                let nullable =
                    column.read().field_type.flags() & tidb_datatype::FieldTypeFlags::NOT_NULL == 0;
                let (column_name, expression) = match &column.generated {
                    Some(generated) if table.is_hidden(*offset) => {
                        ("NULL".to_owned(), text(&generated.expr_text))
                    }
                    _ => (column.read().name.original().to_owned(), Datum::Null),
                };
                let prefix = index.prefix_length(position);
                rows.push(statistics_row(
                    &schema,
                    &table_name,
                    StatisticsIndex {
                        name: index.read().name.original(),
                        unique: index.read().unique,
                        comment: &index.read().comment,
                        visible: (!index.read().invisible),
                    },
                    StatisticsKeyPart {
                        sequence: position + 1,
                        column_name: &column_name,
                        sub_part: if prefix == UNSPECIFIED_LENGTH {
                            Datum::Null
                        } else {
                            Datum::Int(prefix)
                        },
                        nullable,
                        expression,
                    },
                ));
            }
        }
    }
    rows
}

struct StatisticsIndex<'a> {
    name: &'a str,
    unique: bool,
    comment: &'a str,
    visible: bool,
}

struct StatisticsKeyPart<'a> {
    sequence: usize,
    column_name: &'a str,
    sub_part: Datum,
    nullable: bool,
    expression: Datum,
}

/// One `STATISTICS` row.
fn statistics_row(
    schema: &str,
    table_name: &str,
    index: StatisticsIndex<'_>,
    part: StatisticsKeyPart<'_>,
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
        Datum::Int(part.sequence as i64),
        text(part.column_name),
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

/// Go `setDataFromTableConstraints`.
fn table_constraints_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, PrivMask::Table) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        if table.pk_handle_offset().is_some() {
            rows.push(table_constraint_row(
                &schema,
                &table_name,
                "PRIMARY",
                "PRIMARY KEY",
            ));
        }
        for index in table.indexes() {
            if !index.read().unique {
                continue;
            }
            let constraint_type = if index.read().primary {
                "PRIMARY KEY"
            } else {
                "UNIQUE"
            };
            rows.push(table_constraint_row(
                &schema,
                &table_name,
                index.read().name.original(),
                constraint_type,
            ));
        }
for foreign_key in table.read_meta().foreign_keys.iter_deref() {
    let foreign_key = foreign_key.read();
            if foreign_key.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            rows.push(table_constraint_row(
                &schema,
                &table_name,
                foreign_key.name.original(),
                "FOREIGN KEY",
            ));
        }
        for constraint in table.constraints() {
            // CHECK_CONSTRAINTS reports only public constraints.
            if constraint.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            rows.push(table_constraint_row(
                &schema,
                &table_name,
                constraint.name.original(),
                "CHECK",
            ));
        }
    }
    rows
}

fn referential_constraints_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
for foreign_key in table.read_meta().foreign_keys.iter_deref() {
    let foreign_key = foreign_key.read();
            if foreign_key.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            let ref_schema = match foreign_key.ref_schema.original() {
                "" => schema.as_str(),
                ref_schema => ref_schema,
            };
            rows.push(vec![
                text(CATALOG),
                text(&schema),
                text(foreign_key.name.original()),
                text(CATALOG),
                text(ref_schema),
                text("PRIMARY"),
                text("NONE"),
                text(referential_rule(foreign_key.on_update)),
                text(referential_rule(foreign_key.on_delete)),
                text(&table_name),
                text(foreign_key.ref_table.original()),
            ]);
        }
    }
    rows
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

/// One `TABLE_CONSTRAINTS` row.
/// Go `setDataFromCheckConstraints` / `setDataFromTiDBCheckConstraints`
/// (`infoschema_reader.go:937`/`:982`): each PUBLIC check constraint of a
/// table the session holds any table privilege on, its clause parenthesized; the TiDB form
/// adds the table's name and id.
fn check_constraints_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    tidb_form: bool,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, PrivMask::Table) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        for constraint in table.constraints() {
            if constraint.state != tidb_model::SchemaState::PUBLIC {
                continue;
            }
            let mut row = vec![
                text(CATALOG),
                text(&schema),
                text(constraint.name.original()),
                text(&format!("({})", constraint.expr_string)),
            ];
            if tidb_form {
                row.push(text(&table_name));
                row.push(Datum::Int(table.table_id()));
            }
            rows.push(row);
        }
    }
    rows
}

/// Go `setDataFromKeywords` (`infoschema_reader.go:4055`): `parser.Keywords`
/// in its own order, RESERVED as 1 or 0.
fn keywords_rows() -> Vec<Vec<Datum>> {
    tidb_lexer::KEYWORDS
        .iter()
        .map(|keyword| vec![text(keyword.word), Datum::Int(i64::from(keyword.reserved))])
        .collect()
}

fn table_constraint_row(
    schema: &str,
    table_name: &str,
    constraint_name: &str,
    constraint_type: &str,
) -> Vec<Datum> {
    vec![
        text(CATALOG),
        text(schema),
        text(constraint_name),
        text(schema),
        text(table_name),
        text(constraint_type),
    ]
}

/// Every schema, including the virtual one.
///
/// The filter here is Go's `setDataFromSchemata`
/// (`infoschema_reader.go` around line 439):
/// `RequestVerification(schema, "", "", AllPrivMask)` -- a GLOBAL or
/// `mysql.db` privilege, NOT the wider `DBIsVisible` that `SHOW DATABASES`
/// uses. The two answers really do differ and the difference is measured: an
/// account holding only `GRANT SELECT(a) ON d1.t` (or only
/// `GRANT SELECT ON d1.t`) sees `d1` in `SHOW DATABASES` and does NOT see it
/// here.
fn schemata_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    // go seeds metrics_schema/performance_schema/sys at bootstrap; the
    // catalog here doesn't carry them as objects, so synthesize their rows
    // (the utf8mb4/utf8mb4_bin defaults go's bootstrap settles).
    let synthesized: Vec<Vec<Datum>> = [
        ("METRICS_SCHEMA", "utf8mb4"),
        ("PERFORMANCE_SCHEMA", "utf8mb4"),
        ("sys", "utf8mb4"),
    ]
    .iter()
    .filter(|(display, _)| visibility.allows(display, "", ANY_PRIV))
    .map(|(display, charset)| {
        vec![
            text(CATALOG),
            text(display),
            text(charset),
            text("utf8mb4_bin"),
            Datum::Null,
            Datum::Null,
        ]
    })
    .collect();
    catalog
        .database_names()
        .into_iter()
        .filter(|name| visibility.allows(name, "", ANY_PRIV))
        .filter(|name| {
            !matches!(
                name.go_to_lower().as_str(),
                "metrics_schema" | "performance_schema" | "sys"
            )
        })
        .map(|name| {
            // Go reads `DBInfo.Charset`/`Collate`, which `CREATE DATABASE`
            // settles and `ALTER DATABASE ... CHARACTER SET` moves; reporting
            // the server default here made that ALTER invisible.
            let charset = catalog
                .database_definition(&name)
                .map_or_else(crate::TableCharset::default, |(_, charset)| charset);
            vec![
                text(CATALOG),
                text(&name),
                text(charset.charset.name()),
                text(charset.collation.name()),
                // Go reports SQL_PATH as NULL, and the placement policy's
                // name when the schema has one.
                Datum::Null,
                catalog
                    .database_placement_policy(&name)
                    .map_or(Datum::Null, |reference| text(reference.name.original())),
            ]
        })
        .chain(synthesized)
        .collect()
}

/// Go `setDataFromSchemataExtensions` (bf712cf67f6): each visible schema's
/// options, `READ ONLY=1` for a read-only one.
fn schemata_extensions_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    const READ_ONLY: &str = "READ ONLY=1";
    let synthesized = ["METRICS_SCHEMA", "PERFORMANCE_SCHEMA", "sys"]
        .into_iter()
        .filter(|display| visibility.allows(display, "", ANY_PRIV))
        .map(|display| vec![text(CATALOG), text(display), text("")]);
    let mut rows: Vec<(String, Vec<Datum>)> = catalog
        .database_names()
        .into_iter()
        .filter(|name| visibility.allows(name, "", ANY_PRIV))
        .filter(|name| !matches!(name.go_to_lower().as_str(), "metrics_schema" | "performance_schema" | "sys"))
        .map(|name| {
            let read_only = catalog.schema_by_name(&name).is_some_and(|database| database.read().read_only);
            (name.go_to_lower(), vec![text(CATALOG), text(&name), text(if read_only { READ_ONLY } else { "" })])
        })
        .chain(synthesized.map(|row| {
            let key = match &row[1] {
                Datum::Bytes(name) => String::from_utf8_lossy(name).go_to_lower(),
                _ => String::new(),
            };
            (key, row)
        }))
        .collect();
    // Go `InfoSchemaSchemataExtractor.ListSchemas`: schemas in name order.
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows.into_iter().map(|(_, row)| row).collect()
}

/// One row per table, in schema then table order.
/// Go `setDataFromPartitions` (`executor/infoschema_reader.go`).
///
/// EVERY visible table produces at least one row. An unpartitioned one gets a
/// single row whose partition columns are all NULL -- not zero rows -- so a
/// client joining against this table still sees it. Reporting nothing for
/// unpartitioned tables would make them look absent rather than unpartitioned.
fn partitions_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
) -> Vec<Vec<Datum>> {
    // Go `types.FromGoTime(table.GetUpdateTime())`: CREATE_TIME is in the
    // server's zone here, not in the session's as in TABLES.
    let zone = &tidb_datatype::SessionTimeZone::Local;
    let mut rows = Vec::new();
    // One row of an object with no partitions: every partition cell NULL, the
    // storage cells at the counts given, CREATE_TIME the creating TSO.
    let unpartitioned_row = |schema: &str,
                             table_name: &str,
                             stats: (u64, u64, u64, u64),
                             update_ts: u64,
                             affinity: Datum| {
        let (row_count, average_row_length, data_length, index_length) = stats;
        vec![
            Datum::Bytes(b"def".to_vec()),
            Datum::Bytes(schema.as_bytes().to_vec()),
            Datum::Bytes(table_name.as_bytes().to_vec()),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::UInt(row_count),
            Datum::UInt(average_row_length),
            Datum::UInt(data_length),
            Datum::Null,
            Datum::UInt(index_length),
            Datum::Null,
            update_time_datum(update_ts, zone),
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            Datum::Null,
            affinity,
            Datum::Null,
        ]
    };
    for (schema, table_name) in visible_tables(catalog, visibility, PrivMask::Select) {
        // Go's partition reader lists views and sequences like any
        // unpartitioned table: every partition cell NULL, zero storage
        // statistics, the creating TSO as CREATE_TIME.
        match catalog.table_in(&schema, &table_name) {
            Some(TableEntry::View(view)) => {
                rows.push(unpartitioned_row(
                    &schema,
                    &table_name,
                    (0, 0, 0, 0),
                    view.read().update_ts,
                    Datum::Null,
                ));
                continue;
            }
            Some(TableEntry::Sequence(sequence)) => {
                rows.push(unpartitioned_row(
                    &schema,
                    &table_name,
                    (0, 0, 0, 0),
                    sequence.update_ts,
                    Datum::Null,
                ));
                continue;
            }
            _ => {}
        }
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        let catalog_value = || Datum::Bytes(b"def".to_vec());
        // Go reports the table's AFFINITY level on every row it emits.
        let affinity = || {
            table.affinity().map_or(Datum::Null, |affinity| {
                Datum::Bytes(affinity.level.clone().into_bytes())
            })
        };
        let Some(partition) = table.partition() else {
            rows.push(unpartitioned_row(
                &schema,
                &table_name,
                table.storage_statistics(),
                table.update_ts(),
                affinity(),
            ));
            continue;
        };
        // Go names the COLUMNS forms differently from the expression forms and
        // prints the column list in place of the expression
        // (`infoschema_reader.go`): `RANGE COLUMNS`, `LIST COLUMNS`, `KEY`.
        let pi = table
            .meta()
            .read()
            .get_partition_info()
            .expect("a partitioned table carries its PartitionInfo");
        let pi = pi.read();
        let columns = pi.columns.snapshot();
        let expression = if columns.is_empty() {
            pi.expr.clone()
        } else {
            columns
                .iter()
                .map(|column| format!("`{}`", column.original()))
                .collect::<Vec<_>>()
                .join(",")
        };
        let method = match &partition.kind {
            crate::PartitionKind::RangeColumns { .. } => "RANGE COLUMNS".to_owned(),
            crate::PartitionKind::ListColumns { .. } => "LIST COLUMNS".to_owned(),
            crate::PartitionKind::Key => "KEY".to_owned(),
            other => other.sql().to_owned(),
        };
        for (ordinal, definition) in pi.definitions.snapshot().iter().enumerate() {
            let (row_count, average_row_length, data_length, index_length) =
                table.partition_storage_statistics(definition.id);
            // Go's `PARTITION_DESCRIPTION`: the RANGE bounds joined by commas,
            // or the LIST tuples with multi-column ones parenthesised.
            let description = match &partition.kind {
                crate::PartitionKind::Range { .. }
                | crate::PartitionKind::RangeColumns { .. } => {
                    definition.less_than.snapshot().join(",")
                }
                crate::PartitionKind::List { .. }
                | crate::PartitionKind::ListColumns { .. } => definition
                    .in_values
                    .snapshot()
                    .into_iter()
                    .map(|tuple| tuple.snapshot())
                    .map(|tuple| {
                        if tuple.len() == 1 {
                            tuple[0].clone()
                        } else {
                            format!("({})", tuple.join(","))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(","),
                _ => String::new(),
            };
            // Go keeps both as strings, so a HASH/KEY description and an
            // absent comment read back as '' rather than NULL.
            let description = Datum::Bytes(description.into_bytes());
            let policy = definition
                .placement_policy_ref
                .as_ref()
                .map_or(Datum::Null, |reference| {
                    Datum::Bytes(reference.read().name.original().as_bytes().to_vec())
                });
            let comment = Datum::Bytes(definition.comment.clone().into_bytes());
            rows.push(vec![
                catalog_value(),
                Datum::Bytes(schema.clone().into_bytes()),
                Datum::Bytes(table_name.clone().into_bytes()),
                Datum::Bytes(definition.name.original().as_bytes().to_vec()),
                Datum::Null,
                // Go's ordinal is ONE-based.
                Datum::Int(ordinal as i64 + 1),
                Datum::Null,
                Datum::Bytes(method.clone().into_bytes()),
                Datum::Null,
                Datum::Bytes(expression.clone().into_bytes()),
                Datum::Null,
                description,
                Datum::UInt(row_count),
                Datum::UInt(average_row_length),
                Datum::UInt(data_length),
                // Go: `uint64(0)` for MAX_DATA_LENGTH and DATA_FREE of a
                // partition definition (NULL for an unpartitioned table).
                Datum::UInt(0),
                Datum::UInt(index_length),
                Datum::UInt(0),
                update_time_datum(table.update_ts(), zone),
                Datum::Null,
                Datum::Null,
                Datum::Null,
                comment,
                Datum::Null,
                Datum::Null,
                Datum::Int(definition.id),
                policy,
                affinity(),
                Datum::Bytes(definition.storage_class_string().into_bytes()),
            ]);
        }
    }
    rows
}

/// Go `autoid.InformationSchemaDBID`.
const INFORMATION_SCHEMA_DB_ID: i64 = (1 << 62) | 1;

use tidb_infoschema::infoschema_meta::INFORMATION_SCHEMA_TABLE_IDS;
use tidb_hack::{GoCaseCompare, GoToLower};

/// The `information_schema.tables` rows for the schema's OWN tables: Go
/// `infoschema_reader.go`'s `setDataFromOneTable` with `metadef.IsMemDB`
/// true, so `TABLE_TYPE` is `SYSTEM VIEW`, the storage numbers are zero, and
/// `TIDB_TABLE_ID` comes from `tableIDMap`. Emitted for EVERY table Go
/// registers, served here or not -- the id and the name are the table's
/// METADATA, from Go's own source; only QUERYING an unserved one refuses.
fn information_schema_tables_rows(
    visibility: &SchemaVisibility,
    zone: &tidb_datatype::SessionTimeZone,
) -> Vec<Vec<Datum>> {
    INFORMATION_SCHEMA_TABLE_IDS
        .iter()
        .filter(|(_, name)| visibility.allows(INFORMATION_SCHEMA, name, ANY_PRIV))
        .map(|(offset, name)| {
            let mut row = vec![
                text(CATALOG),
                text(INFORMATION_SCHEMA),
                text(name),
                text("SYSTEM VIEW"),
                text("InnoDB"),
                Datum::Int(10),
                text("Compact"),
            ];
            // TABLE_ROWS through DATA_FREE: zero, as Go's `EstimateDataLength`
            // answers for a memory table. AUTO_INCREMENT is NULL (no
            // auto-increment column), and CREATE_TIME is `GetUpdateTime()` of
            // a table that never recorded a TSO: the epoch in the session
            // zone. UPDATE_TIME and CHECK_TIME are NULL.
            row.extend(std::iter::repeat_n(Datum::Int(0), 6));
            row.push(Datum::Null);
            row.push(update_time_datum(0, zone));
            row.extend(std::iter::repeat_n(Datum::Null, 2));
            row.push(text("utf8mb4_bin"));
            row.push(Datum::Null);
            row.push(text(""));
            row.push(text(""));
            row.push(Datum::Int(INFORMATION_SCHEMA_DB_ID + offset));
            row.push(Datum::Null);
            row.push(text("NONCLUSTERED"));
            row.push(Datum::Null);
            row.push(text("Normal"));
            row.push(Datum::Null);
            row.push(text(""));
            row
        })
        .collect()
}

// Generated from the go oracle: `SHOW TABLES` + TIDB_TABLE_ID per system schema.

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
        let (db_name, table_name, partition_name) = match check_label_rule(&rule) {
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
        let names = |cell: &Datum| match cell {
            Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).go_to_lower(),
            _ => String::new(),
        };
        let (schema, table) = (names(&job_rows[0][1]), names(&job_rows[0][2]));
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
fn check_label_rule(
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

/// `sys`' own tables with the id Go's bootstrap draws for them: the view is
/// the 112th id under the classic kernel (53 tables, `mysql.tidb_mdl_view`
/// before it) and the third under the next-gen one (`bootstrapSchemas` draws
/// none, the views are its first two objects). Go's own counters, not a
/// reading of the store: a node over a store the other kernel bootstrapped
/// still says its own kernel's id here.
pub fn sys_tables() -> [(&'static str, i64); 1] {
    let id = if tidb_config_kerneltype::is_next_gen() {
        3
    } else {
        112
    };
    [("schema_unused_indexes", id)]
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

/// Go `fetchShowTableStatus`'s restricted SQL over `information_schema.tables`:
/// `SELECT table_name, engine, version, row_format, table_rows,
/// avg_row_length, data_length, max_data_length, index_length, data_free,
/// auto_increment, create_time, update_time, check_time, table_collation,
/// IFNULL(checksum,''), create_options, table_comment ... WHERE
/// lower(table_schema)=? ORDER BY table_name`, over `catalog`'s TABLES rows.
pub fn show_table_status_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ctx: &crate::StmtContext,
    database: &str,
) -> Vec<Vec<Datum>> {
    const TABLE_SCHEMA: usize = 1;
    const TABLE_NAME: usize = 2;
    const CHECKSUM: usize = 18;
    let schema = database.go_to_lower();
    let mut rows = tables_rows(catalog, visibility, ctx)
        .into_iter()
        .filter(|row| {
            tidb_datatype::datum_text::sysvar_datum_text(&row[TABLE_SCHEMA]).is_some_and(|name| name.go_to_lower() == schema)
        })
        .map(|row| {
            let mut status = Vec::with_capacity(18);
            status.push(row[TABLE_NAME].clone());
            status.extend(row[4..CHECKSUM].iter().cloned());
            status.push(match &row[CHECKSUM] {
                Datum::Null => Datum::Bytes(Vec::new()),
                checksum => checksum.clone(),
            });
            status.extend(row[CHECKSUM + 1..=CHECKSUM + 2].iter().cloned());
            status
        })
        .collect::<Vec<_>>();
    // `table_name` is utf8mb4_bin: the ORDER BY compares bytes.
    rows.sort_by(|left, right| match (&left[0], &right[0]) {
        (Datum::Bytes(left), Datum::Bytes(right)) => left.cmp(right),
        _ => std::cmp::Ordering::Equal,
    });
    rows
}

fn tables_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ctx: &crate::StmtContext,
) -> Vec<Vec<Datum>> {
    let zone = &ctx.session_zone();
    // go's TABLES output lists the USER schemas first (the ci-alphabetical
    // order), then information_schema's own tables, then the
    // metrics/performance/sys views -- the oracle's first row is `d10.e1`,
    // not an information_schema row.
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        // information_schema's own tables are listed once, as the SYSTEM
        // VIEW rows below; their catalog entries are not base tables.
        if schema.go_lower_eq(INFORMATION_SCHEMA) {
            continue;
        }
        // go seeds metrics_schema/performance_schema/sys with SYSTEM VIEW
        // rows (InnoDB/Compact, every storage cell zero, ids from its
        // bootstrap block) -- the seeded placeholder tables render the same
        // shape instead of BASE TABLE rows.
        if matches!(
            schema.go_to_lower().as_str(),
            "metrics_schema" | "performance_schema" | "sys"
        ) {
            // The metric tables are listed once, from the generated block
            // below, in the order the oracle shows them.
            if schema.go_lower_eq("metrics_schema") {
                continue;
            }
            let table = match catalog.table_in(&schema, &table_name) {
                Some(TableEntry::Kv(table)) => table,
                _ => continue,
            };
            rows.push(vec![
                text(CATALOG),
                text(&schema),
                text(&table_name),
                text("SYSTEM VIEW"),
                text("InnoDB"),
                Datum::Int(10),
                text("Compact"),
                Datum::Int(0),
                Datum::Int(0),
                Datum::Int(0),
                Datum::Int(0),
                Datum::Int(0),
                Datum::Int(0),
                Datum::Null,
                unix_time_datum(0),
                Datum::Null,
                Datum::Null,
                text("utf8mb4_bin"),
                Datum::Null,
                text(""),
                text(""),
                Datum::Int(table.table_id()),
                Datum::Null,
                text("NONCLUSTERED"),
                Datum::Null,
                text("Normal"),
                Datum::Null,
                text(""),
            ]);
            continue;
        }
        // Go `getAutoIncrementID` asks whether the v2 cache holds the table
        // before anything loads it (this row's own load would).
        let cached_in_v2 = catalog.v2().is_none_or(|v2| {
            v2.table_item_by_name(&schema, &table_name)
                .is_some_and(|item| v2.table_is_cached(item.table_id))
        });
        let table = match catalog.table_in(&schema, &table_name) {
            Some(TableEntry::Kv(table)) => table,
            Some(TableEntry::View(view)) => {
                rows.push(view_tables_row(&schema, &table_name, &view.read(), zone));
                continue;
            }
            Some(TableEntry::Sequence(sequence)) => {
                rows.push(sequence_tables_row(&schema, sequence, zone));
                continue;
            }
            _ => continue,
        };
        let (row_count, average_row_length, data_length, index_length) = table.storage_statistics();
        rows.push(vec![
            text(CATALOG),
            text(&schema),
            text(&table_name),
            text("BASE TABLE"),
            text("InnoDB"),
            Datum::Int(10),
            text("Compact"),
            Datum::UInt(row_count),
            Datum::UInt(average_row_length),
            Datum::UInt(data_length),
            Datum::Int(0),
            Datum::UInt(index_length),
            Datum::Int(0),
            // Go `getAutoIncrementID`: the allocator's `Base() + 1`, 0 while
            // it has drawn nothing; NULL without an auto-increment column.
            // Under infoschema v2 a table the cache does not hold reports 0:
            // "Loading table info from kv storage invalidates the cached
            // auto_increment id."
            table
                .allocated_auto_increment(Some(ctx as &dyn tidb_tblctx::MutateContext))
                .map(|value| {
                    if cached_in_v2 {
                        value
                    } else {
                        0
                    }
                })
                .map_or(Datum::Null, Datum::Int),
            // Go `table.GetUpdateTime().In(loc)`: the creating job's TSO in
            // the session's zone; NULL where the creating tier recorded none.
            update_time_datum(table.update_ts(), zone),
            Datum::Null,
            Datum::Null,
            // Go reads `TableInfo.Collate`, which the table was created with;
            // the server default here made a latin1 table report utf8mb4_bin.
            text(table.charset().collation.name()),
            Datum::Null,
            text(table_create_options(table)),
            text(&table.comment()),
            Datum::Int(table.table_id()),
            sharding_info(&schema, table),
            text(&pk_type(table)),
            table
                .placement_policy()
                .map_or(Datum::Null, |policy| text(policy.name.original())),
            text("Normal"),
            table
                .affinity()
                .map_or(Datum::Null, |affinity| text(&affinity.level)),
            text(&table.storage_class_string()),
        ]);
    }
    // go lists information_schema's own tables after the user schemas.
    rows.extend(information_schema_tables_rows(visibility, zone));
    // go seeds metrics_schema and sys with their own SYSTEM VIEW / VIEW rows
    // (the oracle cells: the epoch CREATE_TIME for the metrics tables; the
    // view's own creation time for sys; the TIDB_TABLE_ID blocks the
    // bootstrap assigned per schema). performance_schema's tables are
    // catalog entries and render through the loop above.
    let sys_tables = sys_tables();
    for (schema_upper, tables, created, is_view) in [
        (
            "METRICS_SCHEMA",
            tidb_infoschema::metricsschema::table_ids(),
            "1970-01-01 08:00:00",
            false,
        ),
        ("sys", &sys_tables[..], "2026-09-24 18:05:56", true),
    ] {
        let created = if schema_upper == "METRICS_SCHEMA" {
            // These tables never recorded a TSO: the epoch, in the session
            // zone, exactly as the memory tables above.
            update_time_datum(0, zone)
        } else {
            tidb_datatype::parse_time(
                created,
                tidb_datatype::TimeType::DateTime,
                0,
                false,
                true,
                false,
                tidb_datatype::SessionTimeZone::utc_ref(),
            )
            .map(|parsed| tidb_datatype::Datum::Time(parsed.time))
            .unwrap_or(tidb_datatype::Datum::Null)
        };
        for (table_name, table_id) in tables {
            if !visibility.allows(schema_upper, table_name, ANY_PRIV) {
                continue;
            }
            let mut row = vec![
                text(CATALOG),
                text(schema_upper),
                text(table_name),
                if is_view {
                    text("VIEW")
                } else {
                    text("SYSTEM VIEW")
                },
                if is_view { Datum::Null } else { text("InnoDB") },
                if is_view { Datum::Null } else { Datum::Int(10) },
                if is_view {
                    Datum::Null
                } else {
                    text("Compact")
                },
            ];
            if is_view {
                // TABLE_ROWS through AUTO_INCREMENT, then CREATE_TIME, then
                // UPDATE_TIME through CREATE_OPTIONS, then TABLE_COMMENT.
                row.extend(std::iter::repeat_n(Datum::Null, 7));
                row.push(created.clone());
                row.extend(std::iter::repeat_n(Datum::Null, 5));
                row.push(text("VIEW"));
            } else {
                row.extend(std::iter::repeat_n(Datum::Int(0), 6));
                row.push(Datum::Null);
                row.push(created.clone());
                row.extend(std::iter::repeat_n(Datum::Null, 2));
                row.push(text("utf8mb4_bin"));
                row.push(Datum::Null);
                row.push(text(""));
                // A metric table's comment is its definition's (`tableInfo.Comment`).
                let comment = tidb_infoschema::metric_table_def::get_metric_table_def(table_name)
                    .filter(|_| schema_upper == "METRICS_SCHEMA")
                    .map_or("", |def| def.comment);
                row.push(text(comment));
            }
            row.push(Datum::Int(*table_id));
            row.push(Datum::Null);
            row.push(text("NONCLUSTERED"));
            row.push(Datum::Null);
            if is_view {
                row.push(Datum::Null);
                row.push(Datum::Null);
                row.push(Datum::Null);
            } else {
                row.push(text("Normal"));
                row.push(Datum::Null);
                row.push(text(""));
            }
            rows.push(row);
        }
    }
    rows
}

/// The `information_schema.tables` row of a view: everything a base table
/// reports about its storage is NULL, `TABLE_TYPE` and `TABLE_COMMENT` both
/// say `VIEW`, and `TIDB_PK_TYPE` still reports `NONCLUSTERED`.
///
/// DIVERGENCE (documented): `TIDB_TABLE_ID` is NULL here because this tier
/// allocates no id for a view; Go reports the view's own table id.
/// `CREATE_TIME` is NULL for the same reason it is NULL for a base table --
/// nothing records one.
fn view_tables_row(
    schema: &str,
    table_name: &str,
    view: &tidb_model::TableInfo,
    zone: &tidb_datatype::SessionTimeZone,
) -> Vec<Datum> {
    let mut row = vec![text(CATALOG), text(schema), text(table_name), text("VIEW")];
    // ENGINE through CREATE_OPTIONS: sixteen columns a view has no value for.
    row.extend(std::iter::repeat_n(Datum::Null, 16));
    // CREATE_TIME is the creating job's TSO.
    row[14] = update_time_datum(view.update_ts, zone);
    // TABLE_COMMENT, TIDB_TABLE_ID, TIDB_ROW_ID_SHARDING_INFO, TIDB_PK_TYPE.
    row.push(text("VIEW"));
    row.push(if view.id == 0 {
        Datum::Null
    } else {
        Datum::Int(view.id)
    });
    row.push(Datum::Null);
    row.push(text("NONCLUSTERED"));
    // The four trailing TiDB placement/mode columns.
    row.extend(std::iter::repeat_n(Datum::Null, 4));
    row
}

/// Go `setDataFromOneTable` for a sequence: Go stores it as a table with no
/// columns and no collation (`CreateSequence` calls `BuildTableInfo` with
/// neither), so `EstimateDataLength` reports one row and no data, and the
/// collation falls back to the server default.
fn sequence_tables_row(
    schema: &str,
    sequence: &tidb_table::sequence::SequenceDef,
    zone: &tidb_datatype::SessionTimeZone,
) -> Vec<Datum> {
    vec![
        text(CATALOG),
        text(schema),
        text(&sequence.name),
        text("SEQUENCE"),
        text("InnoDB"),
        Datum::Int(10),
        text("Compact"),
        Datum::UInt(1),
        Datum::UInt(0),
        Datum::UInt(0),
        Datum::Int(0),
        Datum::UInt(0),
        Datum::Int(0),
        Datum::Null,
        update_time_datum(sequence.update_ts, zone),
        Datum::Null,
        Datum::Null,
        text(tidb_mysql::DefaultCollationName),
        Datum::Null,
        text(""),
        text(""),
        Datum::Int(sequence.id),
        text("NOT_SHARDED"),
        text("NONCLUSTERED"),
        Datum::Null,
        text("Normal"),
        Datum::Null,
        text(""),
    ]
}

/// One row per view, in schema then view order.
///
/// `CHECK_OPTION` is the view's stored mode, `CASCADED` unless `WITH LOCAL
/// CHECK OPTION` was written -- Go records one on every view, written or not
/// (captured).
///
/// DIVERGENCE (documented): `IS_UPDATABLE` is always `NO`, which is what Go
/// reports for every view this tier can create -- no view here is updatable.
fn non_empty_or<'a>(value: &'a str, default: &'a str) -> &'a str {
    if value.is_empty() {
        default
    } else {
        value
    }
}

fn views_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::View(view)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        let table = view.read();
        let view = table.view.as_ref().expect("a view entry holds a view").read();
        rows.push(vec![
            text(CATALOG),
            text(&schema),
            text(&table_name),
            text(&view.select_stmt),
            text(view.check_option.sql()),
            text("NO"),
            text(&view.definer.as_deref().map(ToString::to_string).unwrap_or_default()),
            text(view.security.sql()),
            // Go reads the view's own charset and collation (the session's
            // connection ones at CREATE VIEW), falling back to the defaults.
            text(non_empty_or(&table.charset, CHARSET)),
            text(non_empty_or(&table.collate, COLLATION)),
        ]);
    }
    rows
}

/// Go `GetShardingInfo` (`pkg/infoschema/tables.go`): the AUTO_RANDOM branch
/// prints the shard bit count (with a RANGE BITS suffix only when the range
/// bits are non-default), then SHARD_BITS, then the two NOT_SHARDED forms.
/// NULL for a table of a system schema.
fn sharding_info(schema: &str, table: &TableCommon) -> Datum {
    if tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
        return Datum::Null;
    }
    let info = if let Some(spec) = table.auto_random() {
        let mut info = format!("PK_AUTO_RANDOM_BITS={}", spec.shard_bits);
        if spec.range_bits != 0 && spec.range_bits != 64 {
            info = format!("{info}, RANGE BITS={}", spec.range_bits);
        }
        info
    } else if table.shard_row_id_bits() > 0 {
        format!("SHARD_BITS={}", table.shard_row_id_bits())
    } else if table.pk_handle_offset().is_some() {
        "NOT_SHARDED(PK_IS_HANDLE)".to_owned()
    } else {
        "NOT_SHARDED".to_owned()
    };
    text(&info)
}

/// Go `TIDB_PK_TYPE`: how the primary key is stored.
fn pk_type(table: &TableCommon) -> String {
    if table.pk_handle_offset().is_some() || !table.common_handle_offsets().is_empty() {
        "CLUSTERED".to_owned()
    } else {
        "NONCLUSTERED".to_owned()
    }
}

/// Go `information_schema.tables.CREATE_OPTIONS`: partitioning takes
/// precedence, otherwise an enabled table cache is reported as `cached=on`.
fn table_create_options(table: &TableCommon) -> &'static str {
    if table.partition().is_some() {
        "partitioned"
    } else if table.is_cached() {
        "cached=on"
    } else {
        ""
    }
}

/// One row per column of every table.
///
/// The only retriever that does NOT filter with `AllPrivMask`: Go's
/// `setDataForColumnsWithOneTable` (`infoschema_reader.go` around line 1095)
/// walks `mysql.AllColumnPrivs` and admits the table when ANY of
/// `SELECT`/`INSERT`/`UPDATE`/`REFERENCES` is held, so a table reachable only
/// through, say, a `DROP` grant lists no columns.
fn columns_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    ctx: &crate::StmtContext,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, PrivMask::Column) {
        let privileges = visibility.column_privileges(&schema, &table_name);
        match catalog.table_in(&schema, &table_name) {
            Some(TableEntry::Kv(table)) => {
                // Hidden columns are absent here, and ORDINAL_POSITION
                // counts only the visible ones (Go `ListColumns`' `ord`).
                // Captured: a table with an expression index and columns
                // `a`, `z` reports exactly a|1, z|2.
                for (ordinal, (offset, column)) in table.visible_columns().into_iter().enumerate() {
                    rows.push(column_row(
                        &schema,
                        &table_name,
                        table,
                        ordinal + 1,
                        offset,
                        column,
                        &privileges,
                        ctx,
                    ));
                }
            }
            // A view's columns are its body's, resolved now rather than
            // at CREATE (Go fills them the same way here as DESCRIBE
            // does). A body that no longer resolves drops out of this
            // table entirely, which is what Go answers (captured: a view
            // over a dropped column reports no COLUMNS rows at all).
            Some(TableEntry::View(view)) => {
                let Ok(columns) = crate::view_column_list(&view.read(), &schema, catalog, ctx)
                else {
                    continue;
                };
                for (offset, (name, field_type)) in columns.iter().enumerate() {
                    rows.push(view_column_row(
                        &schema,
                        &table_name,
                        name,
                        field_type,
                        offset,
                        &privileges,
                    ));
                }
            }
            _ => continue,
        }
    }
    rows
}

/// One `COLUMNS` row: `ordinal` is its `ORDINAL_POSITION`, `offset` its
/// place in the stored row.
fn column_row(
    schema: &str,
    table_name: &str,
    table: &TableCommon,
    ordinal: usize,
    offset: usize,
    column: &tidb_table::column::Column,
    privileges: &str,
    ctx: &crate::StmtContext,
) -> Vec<Datum> {
    let field_type = &column.read().field_type;
    let not_null = field_type.flags() & 1 != 0;
    let TypeCells {
        char_max,
        char_octet,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        charset_name,
        collation_name,
    } = type_cells(field_type);

    vec![
        text(CATALOG),
        text(schema),
        text(table_name),
        text(column.read().name.original()),
        Datum::Int(ordinal as i64),
        match &column.default_value {
            // Go `NewColDesc`: `NoDefaultValueFlag` reports no default.
            _ if field_type.has_flag(tidb_datatype::FieldTypeFlags::NO_DEFAULT_VALUE) => {
                Datum::Null
            }
            Some(tidb_table::column_default::ColumnDefault::Value(Datum::Null)) | None => {
                Datum::Null
            }
            // Go `infoschema_reader.go` fills COLUMN_DEFAULT from
            // `ColDesc.DefaultValue`, the same string `SHOW COLUMNS` reports,
            // so a computed default reports its stored text unparenthesised.
            Some(tidb_table::column_default::ColumnDefault::Value(value)) => {
                // Go's INFORMATION_SCHEMA retriever deliberately keeps the
                // stored metadata text when GetColDefaultValue cannot
                // materialize it; SHOW propagates the same conversion error.
                let visible = crate::show::columns::literal_column_default_text(
                    value,
                    column,
                    ctx.query_default_conversion_flags(),
                    &ctx.session_zone(),
                )
                .ok()
                .flatten()
                .or_else(|| crate::show::columns::column_default_text(value, field_type))
                .unwrap_or_default();
                text(&visible)
            }
            Some(computed) => match computed.column_desc_text(field_type) {
                Some(stored) => text(&stored),
                None => Datum::Null,
            },
        },
        text(if not_null { "NO" } else { "YES" }),
        text(&data_type_of(field_type)),
        char_max,
        char_octet,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        charset_name,
        collation_name,
        text(&field_type.info_schema_str(strict_integer_display_width())),
        text(crate::show::columns::column_key_flag(field_type)),
        text(&crate::show::columns::column_extra(
            field_type,
            table.auto_increment_offset() == Some(offset),
            column.generated.as_ref().map(|generated| generated.stored),
            column
                .default_value
                .as_ref()
                .is_some_and(tidb_table::column_default::ColumnDefault::is_default_generated),
        )),
        text(privileges),
        // Go `COLUMN_COMMENT`, from `ColumnInfo.Comment`.
        text(&column.read().comment),
        // Go `GENERATION_EXPRESSION`, `ColumnInfo.GeneratedExprString`.
        text(
            column
                .generated
                .as_ref()
                .map_or("", |generated| generated.expr_text.as_str()),
        ),
        Datum::Null,
    ]
}

/// The `COLUMNS` cells a column's type alone decides.
struct TypeCells {
    char_max: Datum,
    char_octet: Datum,
    numeric_precision: Datum,
    numeric_scale: Datum,
    datetime_precision: Datum,
    charset_name: Datum,
    collation_name: Datum,
}

/// Go `dataForColumnsInTable`'s type cells: SET reports the summed element
/// lengths plus the separating commas, ENUM its longest element, a string
/// type its length, a fractionable type its precision, a numeric type its
/// precision and scale, and the NULL type zero lengths. The octet length is
/// `calcCharOctLength`, the charset's bytes per character times the length.
/// A column without a charset reports no charset or collation
/// (`table.NewColDesc`).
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
    let (charset_name, collation_name) = if field_type.has_charset() {
        (
            text(field_type.charset_name()),
            text(field_type.collation_name()),
        )
    } else {
        (Datum::Null, Datum::Null)
    };
    let mut cells = TypeCells {
        char_max: Datum::Null,
        char_octet: Datum::Null,
        numeric_precision: Datum::Null,
        numeric_scale: Datum::Null,
        datetime_precision: Datum::Null,
        charset_name,
        collation_name,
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
            cells.numeric_precision = Datum::Int(numeric_precision_of(field_type, flen));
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

/// One `COLUMNS` row for a view's column.
///
/// A view has no storage metadata, so the key, default, extra and comment
/// cells are all the empty answers Go gives (captured: `COLUMN_KEY` and
/// `EXTRA` empty, `COLUMN_DEFAULT` NULL, `IS_NULLABLE` YES, and the same
/// `PRIVILEGES` string a base table's column carries).
fn view_column_row(
    schema: &str,
    table_name: &str,
    name: &str,
    field_type: &FieldType,
    offset: usize,
    privileges: &str,
) -> Vec<Datum> {
    let TypeCells {
        char_max,
        char_octet,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        ..
    } = type_cells(field_type);
    vec![
        text(CATALOG),
        text(schema),
        text(table_name),
        text(name),
        Datum::Int((offset + 1) as i64),
        Datum::Null,
        text("YES"),
        text(&data_type_of(field_type)),
        char_max,
        char_octet,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        // Go `NewColDesc(table.ToColumn(col))` reads the view's STORED
        // column, which carries no charset or collation.
        Datum::Null,
        Datum::Null,
        text(&field_type.info_schema_str(strict_integer_display_width())),
        text(""),
        text(""),
        text(privileges),
        text(""),
        text(""),
        Datum::Null,
    ]
}

/// Go `DATA_TYPE`: the bare type name, `types.TypeToStr` of the column's code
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
    tidb_datatype::type_to_str(code, field_type.charset_name()).to_owned()
}

/// Go `getNumericPrecision`. `flen` is the caller's length with the type's
/// default already substituted, which is what makes an unwritten `DECIMAL`
/// report 10 and a `DECIMAL(20,4)` report 20.
///
/// MEDIUMINT and BIGINT report a WIDER precision when unsigned; the MEDIUMINT
/// pair is MySQL bug 69042, which TiDB reproduces deliberately.
fn numeric_precision_of(field_type: &FieldType, flen: i64) -> i64 {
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
fn character_sets_rows() -> Vec<Vec<Datum>> {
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

fn engines_rows() -> Vec<Vec<Datum>> {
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

fn tidb_indexes_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    // go `setDataFromIndexes`: `ListSchemasAndTables` walks schemas in
    // ci-alphabetical order (`ListSchemas` sorts `AllSchemaNames`), and the
    // tables of each schema in the meta KV's KEY BYTE ORDER —
    // `meta.ListTables` scans the raw `t<id>` rows, so `t1063` sorts before
    // `t428` and id length matters, not magnitude. Each visible table then
    // contributes one row per key part, with go's own column spellings (the
    // expression parts carry COLUMN_NAME 'NULL' beside the expression text;
    // the clustered table's primary reads CLUSTERED 'YES').
    let mut entries: Vec<(String, String, Vec<Datum>)> = Vec::new();
    for (schema, table_name) in visible_tables(catalog, visibility, ANY_PRIV) {
        let Some(TableEntry::Kv(table)) = catalog.table_in(&schema, &table_name) else {
            continue;
        };
        let meta_key = format!("t{}", table.table_id());
        if let Some(offset) = table.pk_handle_offset() {
            entries.push((
                schema.go_to_lower(),
                meta_key.clone(),
                vec![
                    text(&schema),
                    text(&table_name),
                    Datum::Int(0),
                    text("PRIMARY"),
                    Datum::Int(1),
                    text(&table.columns()[offset].read().name.original()),
                    Datum::Null,
                    text(""),
                    Datum::Null,
                    Datum::Int(0),
                    text("YES"),
                    text("YES"),
                    Datum::Int(0),
                    Datum::Null,
                ],
            ));
        }
        for index in table.indexes() {
            // Go `setDataFromIndex`: a common handle's primary key is the
            // clustered index; `ConditionExprString` is a partial index's
            // predicate.
            let clustered = if index.clustered_primary { "YES" } else { "NO" };
            let predicate = table
                .partial_index_condition_string(index.read().id)
                .map_or(Datum::Null, |condition| text(&condition));
            for (position, offset) in index.column_offsets.iter().enumerate() {
                let column = &table.columns()[*offset];
                let prefix = index.prefix_length(position);
                // An expression key part is a hidden column: Go reports
                // COLUMN_NAME 'NULL' beside its expression text.
                let generated_expr = column
                    .generated
                    .as_ref()
                    .filter(|_| table.is_hidden(*offset))
                    .map(|generated| generated.expr_text.clone());
                entries.push((
                    schema.go_to_lower(),
                    meta_key.clone(),
                    vec![
                        text(&schema),
                        text(&table_name),
                        Datum::Int(i64::from(!index.read().unique)),
                        text(index.read().name.original()),
                        Datum::Int(position as i64 + 1),
                        match &generated_expr {
                            Some(_) => text("NULL"),
                            None => text(column.read().name.original()),
                        },
                        if prefix == UNSPECIFIED_LENGTH {
                            Datum::Null
                        } else {
                            Datum::Int(prefix)
                        },
                        text(&index.read().comment),
                        match &generated_expr {
                            Some(expr) => text(expr),
                            None => Datum::Null,
                        },
                        Datum::Int(index.read().id),
                        text(if !index.read().invisible { "YES" } else { "NO" }),
                        text(clustered),
                        Datum::Int(i64::from(index.read().global)),
                        predicate.clone(),
                    ],
                ));
            }
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    entries.into_iter().map(|(_, _, row)| row).collect()
}

/// Go `memtableRetriever.setDataForMetricTables`: one row per metric table,
/// sorted by name, with the labels comma-joined.
fn metrics_tables_rows() -> Vec<Vec<Datum>> {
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

/// Go setDataFromSequences reads the schema definition, never allocator state.
fn sequences_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    visible_tables(catalog, visibility, ANY_PRIV)
        .into_iter()
        .filter_map(|(schema, name)| {
            let sequence = catalog.sequence_in(&schema, &name)?;
            let info = sequence.allocator.info();
            Some(vec![
                text(CATALOG),
                text(&schema),
                text(&sequence.name),
                Datum::Int(i64::from(info.cache)),
                Datum::Int(info.cache_value),
                Datum::Int(i64::from(info.cycle)),
                Datum::Int(info.increment),
                Datum::Int(info.max_value),
                Datum::Int(info.min_value),
                Datum::Int(info.start),
                text(&sequence.comment),
            ])
        })
        .collect()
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
    let escaped = tidb_sqlescape::must_escape_sql_text("%?", &[tidb_sqlescape::SqlArg::String(value.as_bytes())]);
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
    const MAX_COUNT: usize = 1024;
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
fn resource_groups_rows(catalog: &crate::SessionExtendedInfoSchema) -> Vec<Vec<Datum>> {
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
        use tidb_model::ResourceGroupRunawayAction as Action;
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
        if runaway.watch_type != tidb_model::ResourceGroupRunawayWatch::NONE {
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
fn collations_rows() -> Vec<Vec<Datum>> {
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

/// Every table of `catalog`, with its schema's name, in Go's
/// `ListSchemasAndTables` order.
fn all_table_infos(catalog: &SessionExtendedInfoSchema) -> Vec<(String, tidb_model::TableInfo)> {
    visible_tables(catalog, &SchemaVisibility::unrestricted(), ANY_PRIV)
        .into_iter()
        .filter_map(|(schema, table)| {
            catalog.table_info_by_name(&schema, &table).map(|(_, info)| (schema, info.read().clone()))
        })
        .collect()
}

/// A table's `(schema name, info)` by ID (Go `is.TableByID` and
/// `infoschema.SchemaByTable`).
fn table_info_and_schema_by_id(catalog: &SessionExtendedInfoSchema, table_id: i64) -> Option<(String, tidb_model::TableInfo)> {
    let info = catalog.table_info_by_id(table_id)?.read().clone();
    let schema = catalog.schema_name_by_table_id(table_id)?;
    Some((schema, info))
}

/// Go master `memtableRetriever.setDataFromTiDBMViews`.
fn tidb_mviews_rows(
    catalog: &SessionExtendedInfoSchema,
    visibility: &SchemaVisibility,
    zone: &tidb_datatype::SessionTimeZone,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table) in all_table_infos(catalog) {
        let Some(mview) = table.materialized_view.as_ref().map(|info| info.read().clone()) else {
            continue;
        };
        if !visibility.allows(&schema, table.name.original(), ANY_PRIV) {
            continue;
        }
        rows.push(vec![
            text(CATALOG),
            text(&schema),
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
    rows
}

/// Go master `memtableRetriever.setDataFromTiDBMLogs`: a log is shown to a
/// session that may SELECT it or its base table.
fn tidb_mlogs_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table) in all_table_infos(catalog) {
        let Some(mlog) = table.materialized_view_log.as_ref().map(|info| info.read().clone()) else {
            continue;
        };
        // Go `getMLogBaseTableInfo`.
        let base_id = mlog.base_table_id;
        let (base_schema, base_name) = match (base_id != 0).then(|| table_info_and_schema_by_id(catalog, base_id)).flatten() {
            Some((base_schema, base)) => (base_schema, base.name.original().to_owned()),
            None => (schema.clone(), String::new()),
        };
        let need_output = visibility.allows(&schema, table.name.original(), PrivMask::Select)
            || (!base_name.is_empty() && visibility.allows(&base_schema, &base_name, PrivMask::Select));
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
            text(&schema),
            Datum::Int(table.id),
            text(table.name.original()),
            text(&columns.join(",")),
            text(CATALOG),
            text(&base_schema),
            Datum::Int(base_id),
            text(&base_name),
            purge(&mlog.purge_method),
            purge(&mlog.purge_start_with),
            purge(&mlog.purge_next),
        ]);
    }
    rows
}

/// Go master `memtableRetriever.setDataFromTiDBTableMViewDependencies`: one
/// row per base table, its log and each dependent view, shown to a session
/// that may SELECT the base table, its log or the view.
fn tidb_table_mview_dependencies_rows(catalog: &SessionExtendedInfoSchema, visibility: &SchemaVisibility) -> Vec<Vec<Datum>> {
    let mut rows = Vec::new();
    for (schema, table) in all_table_infos(catalog) {
        let Some(base) = table.materialized_view_base.as_ref().map(|info| info.read().clone()) else {
            continue;
        };
        // Go `getBaseTableMLogInfo`.
        if base.mlog_id == 0 {
            continue;
        }
        let Some(mlog_name) = catalog
            .table_info_by_id(base.mlog_id)
            .filter(|mlog| mlog.read().materialized_view_log.is_some())
            .map(|mlog| mlog.read().name.original().to_owned())
        else {
            continue;
        };
        let need_output = visibility.allows(&schema, table.name.original(), PrivMask::Select)
            || visibility.allows(&schema, &mlog_name.go_to_lower(), PrivMask::Select);
        // Go `getBaseTableMViewDependencies`.
        let mut seen = std::collections::HashSet::new();
        let mut deps: Vec<(String, i64, String)> = Vec::new();
        for mview_id in base.mview_ids.iter().copied() {
            if seen.contains(&mview_id) {
                continue;
            }
            let Some((mview_schema, mview)) = table_info_and_schema_by_id(catalog, mview_id) else {
                continue;
            };
            if mview.materialized_view.is_none() {
                continue;
            }
            seen.insert(mview_id);
            deps.push((mview_schema, mview.id, mview.name.original().to_owned()));
        }
        deps.sort_by(|(left_schema, left_id, left_name), (right_schema, right_id, right_name)| {
            left_schema
                .go_to_lower()
                .cmp(&right_schema.go_to_lower())
                .then_with(|| left_name.go_to_lower().cmp(&right_name.go_to_lower()))
                .then_with(|| left_id.cmp(right_id))
        });
        for (mview_schema, mview_id, mview_name) in deps {
            if !(need_output || visibility.allows(&mview_schema, &mview_name.go_to_lower(), PrivMask::Select)) {
                continue;
            }
            rows.push(vec![
                text(CATALOG),
                text(&schema),
                Datum::Int(table.id),
                text(table.name.original()),
                Datum::Int(base.mlog_id),
                text(&mlog_name),
                text(CATALOG),
                text(&mview_schema),
                Datum::Int(mview_id),
                text(&mview_name),
            ]);
        }
    }
    rows
}

/// Go `dataForAnalyzeStatusHelper` over the recorded jobs.
pub fn data_for_analyze_status_helper(
    provider: Option<&dyn tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeStatusProvider>,
    ctx: &tidb_gocontext::Context,
    visibility: &SchemaVisibility,
    session_zone: &tidb_datatype::SessionTimeZone,
    stats_handle: &tidb_stats_handle::StatsHandle,
    catalog: &SessionExtendedInfoSchema,
) -> Result<Vec<Vec<Datum>>, DriverError> {
    let jobs = match provider {
        Some(provider) => provider
            .load_analyze_status()
            .map_err(DriverError::unsupported)?,
        None => Vec::new(),
    };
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
                ctx, provider, stats_handle, catalog, start_time, &job,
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

/// Go `getRemainDurationForAnalyzeStatusHelper`: a running job's remaining
/// time, its progress and the table's estimated row count.
fn get_remain_duration_for_analyze_status_helper(
    ctx: &tidb_gocontext::Context,
    provider: Option<&dyn tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeStatusProvider>,
    stats_handle: &tidb_stats_handle::StatsHandle,
    catalog: &SessionExtendedInfoSchema,
    start_time_utc: tidb_datatype::Time,
    job: &tidb_stats::AnalyzeStatusJob,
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
        total_cnt = provider.map_or(0, |provider| {
            provider.approximate_table_count(ctx, tid, &job.table_schema, &job.table_name, &job.partition_name)
        });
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
