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

//! Go `pkg/planner/core/memtable_infoschema_extractor.go`: the predicate
//! extractor of the `information_schema` tables that list schema objects.
//!
//! Every value is lower-cased and every `LIKE` becomes a case-insensitive
//! regexp, so `table_name = 'T'` finds table `t`: the readers look objects up
//! by name, case-insensitively, through the listing functions here
//! ([`InfoSchemaBaseExtractor::list_schemas_and_tables`] and the others). The
//! name predicates stay above the scan too, with their SQL collation.

use std::collections::{BTreeMap, HashSet};

use regex::Regex;
use tidb_ast::CiString;
use tidb_datatype::{Datum, FieldName};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_hack::go_to_lower;
use tidb_infoschema::cluster_catalog::ClusterCatalogError;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::table::TempTableType;
use tidb_model::{ColumnInfo, GoShared, TableInfo};

use crate::memtable_predicate_extractor::{
    extract_string_from_string_set, extract_string_from_string_slice, ExtractHelper, StringSet,
};

/// Go's `schemaAndTable`: a listed table under its schema's name.
pub type SchemaAndTable = (CiString, GoShared<TableInfo>);

/// Go `extractableCols`: the columns of the listed table that name a schema,
/// a table, a table ID and a partition ID. An empty name is no such column.
#[derive(Clone, Copy, Debug, Default)]
struct ExtractableCols {
    schema: &'static str,
    table: &'static str,
    table_id: &'static str,
    partition_id: &'static str,
}

/// Go's typed `InfoSchema*Extractor` wrappers, by the table they serve.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InfoSchemaExtractorKind {
    /// Go `InfoSchemaIndexesExtractor` (`TIDB_INDEXES`).
    Indexes,
    /// Go `InfoSchemaTablesExtractor` (`TABLES`).
    Tables,
    /// Go `InfoSchemaDDLExtractor` (`DDL_JOBS`).
    Ddl,
    /// Go `InfoSchemaViewsExtractor` (`VIEWS`).
    Views,
    /// Go `InfoSchemaKeyColumnUsageExtractor` (`KEY_COLUMN_USAGE`).
    KeyColumnUsage,
    /// Go `InfoSchemaTableConstraintsExtractor` (`TABLE_CONSTRAINTS`).
    TableConstraints,
    /// Go `InfoSchemaPartitionsExtractor` (`PARTITIONS`).
    Partitions,
    /// Go `InfoSchemaStatisticsExtractor` (`STATISTICS`).
    Statistics,
    /// Go `InfoSchemaSchemataExtractor` (`SCHEMATA`).
    Schemata,
    /// Go `InfoSchemaCheckConstraintsExtractor` (`CHECK_CONSTRAINTS`).
    CheckConstraints,
    /// Go `InfoSchemaTiDBCheckConstraintsExtractor` (`TIDB_CHECK_CONSTRAINTS`).
    TiDBCheckConstraints,
    /// Go `InfoSchemaReferConstExtractor` (`REFERENTIAL_CONSTRAINTS`).
    ReferConst,
    /// Go `InfoSchemaSequenceExtractor` (`SEQUENCES`).
    Sequence,
    /// Go `InfoSchemaColumnsExtractor` (`COLUMNS`).
    Columns,
    /// Go `InfoSchemaTiDBIndexUsageExtractor` (`TIDB_INDEX_USAGE`).
    TiDBIndexUsage,
    /// Go master `InfoSchemaTiDBMViewsExtractor` (`TIDB_MVIEWS`).
    TiDBMViews,
    /// Go master `InfoSchemaTiDBMLogsExtractor` (`TIDB_MLOGS`).
    TiDBMLogs,
    /// Go master `InfoSchemaTiDBTableMViewDependenciesExtractor`
    /// (`TIDB_TABLE_MVIEW_DEPENDENCIES`).
    TiDBTableMViewDependencies,
}

const TABLE_SCHEMA: &str = "table_schema";
const TABLE_NAME: &str = "table_name";
const TIDB_TABLE_ID: &str = "tidb_table_id";
const PARTITION_NAME: &str = "partition_name";
const TIDB_PARTITION_ID: &str = "tidb_partition_id";
const INDEX_NAME: &str = "index_name";
const SCHEMA_NAME: &str = "schema_name";
const DB_NAME: &str = "db_name";
const CONSTRAINT_SCHEMA: &str = "constraint_schema";
const CONSTRAINT_NAME: &str = "constraint_name";
const TABLE_ID: &str = "table_id";
const SEQUENCE_SCHEMA: &str = "sequence_schema";
const SEQUENCE_NAME: &str = "sequence_name";
const COLUMN_NAME: &str = "column_name";
const DDL_STATE_NAME: &str = "state";
const MVIEW_SCHEMA: &str = "mview_schema";
const MVIEW_NAME: &str = "mview_name";
const MVIEW_ID: &str = "mview_id";
const MLOG_NAME: &str = "mlog_name";
const MLOG_ID: &str = "mlog_id";
const BASE_TABLE_SCHEMA: &str = "base_table_schema";
const BASE_TABLE_NAME: &str = "base_table_name";
const BASE_TABLE_ID: &str = "base_table_id";

/// Go `primaryKeyName`.
const PRIMARY_KEY_NAME: &str = "primary";

/// Go master `InfoSchemaDDLExtractor.Extract`'s job ID bound (5f929142dfb):
/// the largest `job_id >= <integer constant>`, avoiding coercions that could
/// round the bound up and exclude SQL matches.
fn extract_min_job_id(schema: &Schema, names: &[FieldName], predicates: &[Expression]) -> i64 {
    let job_id_cols = ExtractHelper::find_column(schema, names, "job_id");
    let mut min_job_id = 0_i64;
    for predicate in predicates {
        let Expression::ScalarFunction(function) = predicate else {
            continue;
        };
        if function.func_name.lowercase() != "ge" {
            continue;
        }
        let (Some(Expression::Column(column)), Some(Expression::Constant(bound))) =
            (function.args.first(), function.args.get(1))
        else {
            continue;
        };
        if !job_id_cols.contains_key(&column.unique_id)
            || bound.deferred_expr.is_some()
            || bound.param_marker.is_some()
        {
            continue;
        }
        match bound.value {
            Datum::Int(value) => min_job_id = min_job_id.max(value),
            Datum::UInt(value) => {
                if let Ok(value) = i64::try_from(value) {
                    min_job_id = min_job_id.max(value);
                }
            }
            _ => {}
        }
    }
    min_job_id
}

/// Go `patternMatchable`: the name columns a `LIKE` is turned into a regexp
/// for.
const PATTERN_MATCHABLE: &[&str] = &[
    TABLE_SCHEMA,
    TABLE_NAME,
    INDEX_NAME,
    SCHEMA_NAME,
    CONSTRAINT_SCHEMA,
    SEQUENCE_SCHEMA,
    SEQUENCE_NAME,
    COLUMN_NAME,
    MVIEW_SCHEMA,
    MVIEW_NAME,
    MVIEW_ID,
    MLOG_NAME,
    BASE_TABLE_SCHEMA,
    BASE_TABLE_NAME,
    BASE_TABLE_ID,
];

impl InfoSchemaExtractorKind {
    /// Go `extractableColumns`, as each `NewInfoSchema*Extractor` sets it.
    const fn extractable_columns(self) -> ExtractableCols {
        const fn cols(schema: &'static str, table: &'static str, table_id: &'static str, partition_id: &'static str) -> ExtractableCols {
            ExtractableCols { schema, table, table_id, partition_id }
        }
        match self {
            Self::Indexes
            | Self::Views
            | Self::KeyColumnUsage
            | Self::TableConstraints
            | Self::Statistics
            | Self::Columns
            | Self::TiDBIndexUsage => cols(TABLE_SCHEMA, TABLE_NAME, "", ""),
            Self::Tables => cols(TABLE_SCHEMA, TABLE_NAME, TIDB_TABLE_ID, ""),
            Self::Ddl => cols(DB_NAME, TABLE_NAME, "", ""),
            Self::Partitions => cols(TABLE_SCHEMA, TABLE_NAME, "", TIDB_PARTITION_ID),
            Self::Schemata => cols(SCHEMA_NAME, "", "", ""),
            Self::CheckConstraints => cols(CONSTRAINT_SCHEMA, "", "", ""),
            Self::TiDBCheckConstraints => cols(CONSTRAINT_SCHEMA, TABLE_NAME, TABLE_ID, ""),
            Self::ReferConst => cols(CONSTRAINT_SCHEMA, TABLE_NAME, "", ""),
            Self::Sequence => cols(SEQUENCE_SCHEMA, SEQUENCE_NAME, "", ""),
            Self::TiDBMViews => cols(TABLE_SCHEMA, MVIEW_NAME, MVIEW_ID, ""),
            Self::TiDBMLogs => cols(TABLE_SCHEMA, MLOG_NAME, MLOG_ID, ""),
            Self::TiDBTableMViewDependencies => cols(TABLE_SCHEMA, TABLE_NAME, TABLE_ID, ""),
        }
    }

    /// Go `colNames`, as each `NewInfoSchema*Extractor` sets it.
    const fn col_names(self) -> &'static [&'static str] {
        match self {
            Self::Indexes | Self::Views => &[TABLE_SCHEMA, TABLE_NAME],
            Self::Tables => &[TABLE_SCHEMA, TABLE_NAME, TIDB_TABLE_ID],
            Self::Ddl => &[DB_NAME, TABLE_NAME, DDL_STATE_NAME],
            Self::KeyColumnUsage | Self::TableConstraints => {
                &[TABLE_SCHEMA, TABLE_NAME, CONSTRAINT_NAME, CONSTRAINT_SCHEMA]
            }
            Self::Partitions => &[TABLE_SCHEMA, TABLE_NAME, TIDB_PARTITION_ID, PARTITION_NAME],
            Self::Statistics | Self::TiDBIndexUsage => &[TABLE_SCHEMA, TABLE_NAME, INDEX_NAME],
            Self::Schemata => &[SCHEMA_NAME],
            Self::CheckConstraints => &[CONSTRAINT_SCHEMA, CONSTRAINT_NAME],
            Self::TiDBCheckConstraints => {
                &[CONSTRAINT_SCHEMA, TABLE_NAME, TABLE_ID, CONSTRAINT_NAME]
            }
            Self::ReferConst => &[CONSTRAINT_SCHEMA, TABLE_NAME, CONSTRAINT_NAME],
            Self::Sequence => &[SEQUENCE_SCHEMA, SEQUENCE_NAME],
            Self::Columns => &[TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME],
            Self::TiDBMViews => &[TABLE_SCHEMA, MVIEW_NAME, MVIEW_ID],
            Self::TiDBMLogs => &[TABLE_SCHEMA, MLOG_NAME, MLOG_ID, BASE_TABLE_SCHEMA, BASE_TABLE_NAME, BASE_TABLE_ID],
            Self::TiDBTableMViewDependencies => {
                &[TABLE_SCHEMA, TABLE_NAME, TABLE_ID, MLOG_NAME, MLOG_ID, MVIEW_SCHEMA, MVIEW_NAME, MVIEW_ID]
            }
        }
    }
}

/// Go `InfoSchemaBaseExtractor`.
#[derive(Clone, Debug)]
pub struct InfoSchemaBaseExtractor {
    helper: ExtractHelper,
    /// Which typed wrapper this is.
    pub kind: InfoSchemaExtractorKind,
    /// Go `SkipRequest`.
    pub skip_request: bool,
    /// Go `ColPredicates`: each extracted column's lower-cased values.
    pub col_predicates: BTreeMap<String, StringSet>,
    /// Go `colsRegexp`: each column's compiled case-insensitive regexps.
    cols_regexp: BTreeMap<String, Vec<Regex>>,
    /// Go `LikePatterns`: each column's patterns as written, for EXPLAIN.
    pub like_patterns: BTreeMap<String, Vec<String>>,
    /// Go `colNames`.
    col_names: &'static [&'static str],
    /// Go `extractableColumns`.
    extractable_columns: ExtractableCols,
    /// Go `InfoSchemaDDLExtractor.MinJobID` (5f929142dfb): bounds descending
    /// history iteration. Zero means no bound.
    pub min_job_id: i64,
}

impl InfoSchemaBaseExtractor {
    /// Go `NewInfoSchema*Extractor()`.
    #[must_use]
    pub fn new(kind: InfoSchemaExtractorKind) -> Self {
        Self {
            helper: ExtractHelper::default(),
            kind,
            skip_request: false,
            col_predicates: BTreeMap::new(),
            cols_regexp: BTreeMap::new(),
            like_patterns: BTreeMap::new(),
            col_names: kind.col_names(),
            extractable_columns: kind.extractable_columns(),
            min_job_id: 0,
        }
    }

    /// Go `InfoSchemaBaseExtractor.Extract`, and `InfoSchemaDDLExtractor`'s
    /// override that extracts but returns every predicate: its reader uses
    /// the state to decide whether to scan history jobs and filters nothing,
    /// so the Selection stays.
    pub(crate) fn extract(
        &mut self,
        schema: &Schema,
        names: &[FieldName],
        predicates: Vec<Expression>,
    ) -> Vec<Expression> {
        let original = (self.kind == InfoSchemaExtractorKind::Ddl).then(|| predicates.clone());
        if self.kind == InfoSchemaExtractorKind::Ddl {
            self.min_job_id = extract_min_job_id(schema, names, &predicates);
        }
        self.col_predicates.clear();
        self.like_patterns.clear();
        self.cols_regexp.clear();
        let all_predicates = predicates.clone();
        let mut remained = predicates;
        // Go master (c4994b2578d): the name predicates the case-insensitive
        // lookup consumed.
        let mut name_predicates: Vec<Expression> = Vec::new();
        let ExtractableCols { table_id, partition_id, .. } = self.extractable_columns;
        for col_name in self.col_names {
            let before_extraction = remained.clone();
            let (rest, skip_request, values) = self
                .helper
                .extract_col(schema, names, remained, col_name, true);
            remained = rest;
            self.skip_request = skip_request;
            if skip_request {
                break;
            }
            if *col_name != table_id && *col_name != partition_id {
                for predicate in before_extraction {
                    if !remained.iter().any(|kept| kept.equal(&predicate)) {
                        name_predicates.push(predicate);
                    }
                }
            }
            if !values.is_empty() {
                self.col_predicates.insert((*col_name).to_owned(), values);
            }
        }
        for col_name in self.col_names {
            if !PATTERN_MATCHABLE.contains(col_name) {
                continue;
            }
            let (new_remained, like_patterns) = ExtractHelper::extract_like_pattern_col(
                schema,
                names,
                remained.clone(),
                col_name,
                true,
                true,
            );
            if like_patterns.is_empty() {
                continue;
            }
            // EXPLAIN shows the patterns as written.
            let (_, old_like_patterns) = ExtractHelper::extract_like_pattern_col(
                schema,
                names,
                remained.clone(),
                col_name,
                true,
                false,
            );
            // Go compiles `(?i)<pattern>`; a pattern that does not compile
            // leaves every predicate in place.
            let regs: Option<Vec<Regex>> = like_patterns
                .iter()
                .map(|pattern| match tidb_go_regexp::compile_with_flags(pattern, true, false, false) {
                    Ok(reg) => Some(reg),
                    Err(error) => {
                        tidb_logutil::bg_logger().warn(
                            "compile regexp failed in infoSchema extractor",
                            &[
                                tidb_log::Field::new("pattern", tidb_log::Value::Str(pattern.clone())),
                                tidb_logutil::zap_error(error.to_string()),
                            ],
                        );
                        None
                    }
                })
                .collect();
            if let Some(regs) = regs {
                remained = new_remained;
                self.like_patterns
                    .insert((*col_name).to_owned(), old_like_patterns);
                self.cols_regexp.insert((*col_name).to_owned(), regs);
            }
        }
        if !self.skip_request {
            // Case-insensitive name lookup only selects candidates. Restore
            // its predicates after pattern extraction so they retain their
            // original SQL collation semantics. Numeric ID predicates are
            // already enforced exactly by the extractor.
            for predicate in all_predicates {
                if name_predicates.iter().any(|name| name.equal(&predicate)) {
                    remained.push(predicate);
                }
            }
        }
        original.unwrap_or(remained)
    }

    /// Go `InfoSchemaBaseExtractor.ExplainInfo`.
    #[must_use]
    pub fn explain_info(&self) -> String {
        let mut info = self.base_explain_info();
        // Go master `InfoSchemaDDLExtractor.ExplainInfo` (5f929142dfb).
        if self.kind == InfoSchemaExtractorKind::Ddl && self.min_job_id > 0 {
            if !info.is_empty() {
                info.push_str(", ");
            }
            info.push_str(&format!("min_job_id:{}", self.min_job_id));
        }
        info
    }

    /// Go `InfoSchemaBaseExtractor.ExplainInfo`.
    fn base_explain_info(&self) -> String {
        if self.skip_request {
            return "skip_request:true".to_owned();
        }
        let mut parts = Vec::new();
        for (col_name, preds) in &self.col_predicates {
            if !preds.is_empty() {
                parts.push(format!(
                    "{col_name}:[{}]",
                    extract_string_from_string_set(preds)
                ));
            }
        }
        for (col_name, patterns) in &self.like_patterns {
            if !patterns.is_empty() {
                parts.push(format!(
                    "{col_name}_pattern:[{}]",
                    extract_string_from_string_slice(patterns)
                ));
            }
        }
        parts.join(", ")
    }

    /// Go `InfoSchemaBaseExtractor.filter(colName, val)`: true when a row
    /// whose `col_name` is `val` must NOT be shown.
    #[must_use]
    fn filter(&self, col_name: &str, val: &str) -> bool {
        if self.skip_request {
            return true;
        }
        if self
            .cols_regexp
            .get(col_name)
            .is_some_and(|regs| regs.iter().any(|re| !re.is_match(val)))
        {
            return true;
        }
        let to_lower = self
            .helper
            .extract_lower_string
            .get(col_name)
            .copied()
            .unwrap_or(false);
        match self.col_predicates.get(col_name) {
            Some(pred_vals) if !pred_vals.is_empty() => {
                if to_lower {
                    return !pred_vals.contains(&go_to_lower(val));
                }
                if let Some(func) = self.helper.pushed_down_funcs.get(col_name) {
                    return !pred_vals.contains(&func.apply(val));
                }
                !pred_vals.contains(val)
            }
            // No predicate on this column filters nothing.
            _ => false,
        }
    }

    /// Go `ListSchemas`: the schemas the predicates name, else every schema,
    /// in name order.
    #[must_use]
    pub fn list_schemas(&self, is: &SessionExtendedInfoSchema) -> Vec<CiString> {
        self.list_predicate_schemas(is).unwrap_or_else(|| {
            let mut schemas: Vec<CiString> = is.all_schemas().iter().map(|schema| schema.read().name.clone()).collect();
            schemas.sort_by(|a, b| a.lowercase().cmp(b.lowercase()));
            self.filter_schema_object_by_regexp(self.extractable_columns.schema, &mut schemas, |schema| schema.original().to_owned());
            schemas
        })
    }

    /// Go `listPredicateSchemas`: the existing schemas the predicates name;
    /// `None` when they name none.
    fn list_predicate_schemas(&self, is: &SessionExtendedInfoSchema) -> Option<Vec<CiString>> {
        let column = self.extractable_columns.schema;
        let names = self.get_schema_object_names(column);
        if names.is_empty() {
            return None;
        }
        let mut schemas: Vec<CiString> =
            names.iter().filter_map(|name| is.schema_by_name(name.lowercase())).map(|schema| schema.read().name.clone()).collect();
        self.filter_schema_object_by_regexp(column, &mut schemas, |schema| schema.original().to_owned());
        Some(schemas)
    }

    /// Go `ListSchemasAndTables`: the tables the predicates select, by ID, by
    /// partition ID or by name, else every table of the listed schemas.
    ///
    /// # Errors
    /// The store's, reading the tables' metadata.
    pub fn list_schemas_and_tables(&self, is: &SessionExtendedInfoSchema) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
        let columns = self.extractable_columns;
        let mut table_names = self.get_schema_object_names(columns.table);
        for (ids, by_partition) in [(columns.table_id, false), (columns.partition_id, true)] {
            let ids = self.get_schema_object_names(ids);
            if ids.is_empty() {
                continue;
            }
            let mut tables = if by_partition {
                find_tables_by_part_id(is, &ids, &table_names)
            } else {
                find_tables_by_id(is, &ids, &table_names)
            };
            self.filter_schema_object_by_regexp(columns.table, &mut tables, extract_str_table_info);
            return Ok(self.find_schemas_for_tables(is, tables));
        }
        if !table_names.is_empty() {
            self.filter_schema_object_by_regexp(columns.table, &mut table_names, |name| name.original().to_owned());
            return find_table_and_schema_by_name(is, &self.list_schemas(is), &table_names);
        }
        self.list_tables_for_each_schema(is, &self.list_schemas(is))
    }

    /// Go `listTablesForEachSchema`.
    fn list_tables_for_each_schema(&self, is: &SessionExtendedInfoSchema, schemas: &[CiString]) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
        let mut listed = Vec::new();
        for schema in schemas {
            let mut tables = is.schema_table_infos(schema.lowercase())?;
            self.filter_schema_object_by_regexp(self.extractable_columns.table, &mut tables, extract_str_table_info);
            listed.extend(tables.into_iter().map(|table| (schema.clone(), table)));
        }
        Ok(listed)
    }

    /// Go `findSchemasForTables`: each table under its schema, without the
    /// tables of schemas the predicates leave out, in name order.
    fn find_schemas_for_tables(&self, is: &SessionExtendedInfoSchema, tables: Vec<GoShared<TableInfo>>) -> Vec<SchemaAndTable> {
        let schemas = self.list_predicate_schemas(is);
        let mut listed = Vec::with_capacity(tables.len());
        for table in tables {
            let (id, db_id) = {
                let table = table.read();
                (table.id, table.db_id)
            };
            let Some(schema) = is.schema_by_id(db_id).map(|schema| schema.read().name.clone()) else {
                tidb_logutil::bg_logger().warn(
                    "schema not found for table info",
                    &[
                        tidb_log::Field::new("tableID", tidb_log::Value::I64(id)),
                        tidb_log::Field::new("dbID", tidb_log::Value::I64(db_id)),
                    ],
                );
                continue;
            };
            if schemas.as_ref().is_none_or(|schemas| schemas.iter().any(|named| named.lowercase() == schema.lowercase())) {
                listed.push((schema, table));
            }
        }
        sort_schema_and_tables(&mut listed);
        listed
    }

    /// Go `getSchemaObjectNames`: the names the predicates give `col_name`, in
    /// order.
    fn get_schema_object_names(&self, col_name: &str) -> Vec<CiString> {
        let mut names: Vec<CiString> =
            self.col_predicates.get(col_name).into_iter().flat_map(|values| values.iter()).map(CiString::new).collect();
        names.sort_by(|a, b| a.lowercase().cmp(b.lowercase()));
        names
    }

    /// Go `filterSchemaObjectByRegexp`.
    fn filter_schema_object_by_regexp<T>(&self, col_name: &str, targets: &mut Vec<T>, str_fn: impl Fn(&T) -> String) {
        if let Some(regs) = self.cols_regexp.get(col_name) {
            targets.retain(|target| {
                let name = str_fn(target);
                regs.iter().all(|re| re.is_match(&name))
            });
        }
    }

    /// Whether `name` is one of the `col_name` names the predicates give, by
    /// lower-case name and regexp.
    fn names_object(&self, col_name: &str, name: &str) -> bool {
        self.col_predicates.get(col_name).is_none_or(|names| names.is_empty() || names.iter().any(|value| go_to_lower(value) == name))
            && self.cols_regexp.get(col_name).is_none_or(|regs| regs.iter().all(|re| re.is_match(name)))
    }

    /// Go `HasTableName`.
    #[must_use]
    pub fn has_table_name(&self, name: &str) -> bool {
        !self.filter(TABLE_NAME, name)
    }

    /// Go `HasTableSchema`.
    #[must_use]
    pub fn has_table_schema(&self, name: &str) -> bool {
        !self.filter(TABLE_SCHEMA, name)
    }

    /// Go `HasConstraint`.
    #[must_use]
    pub fn has_constraint(&self, name: &str) -> bool {
        !self.filter(CONSTRAINT_NAME, name)
    }

    /// Go `HasPrimaryKey`: of `STATISTICS`' index names, or of the
    /// constraints'.
    #[must_use]
    pub fn has_primary_key(&self) -> bool {
        let col_name = if self.kind == InfoSchemaExtractorKind::Statistics { INDEX_NAME } else { CONSTRAINT_NAME };
        !self.filter(col_name, PRIMARY_KEY_NAME)
    }

    /// Go `HasConstraintSchema`.
    #[must_use]
    pub fn has_constraint_schema(&self, name: &str) -> bool {
        !self.filter(CONSTRAINT_SCHEMA, name)
    }

    /// Go `InfoSchemaPartitionsExtractor.HasPartition`.
    #[must_use]
    pub fn has_partition(&self, name: &str) -> bool {
        !self.filter(PARTITION_NAME, name)
    }

    /// Go `InfoSchemaPartitionsExtractor.HasPartitionID`.
    #[must_use]
    pub fn has_partition_id(&self, id: i64) -> bool {
        !self.filter(TIDB_PARTITION_ID, &id.to_string())
    }

    /// Go `InfoSchemaPartitionsExtractor.HasPartitionPred`.
    #[must_use]
    pub fn has_partition_pred(&self) -> bool {
        self.col_predicates.get(PARTITION_NAME).is_some_and(|names| !names.is_empty())
    }

    /// Go `InfoSchemaPartitionsExtractor.HasPartitionIDPred`.
    #[must_use]
    pub fn has_partition_id_pred(&self) -> bool {
        self.col_predicates.get(TIDB_PARTITION_ID).is_some_and(|ids| !ids.is_empty())
    }

    /// Go `InfoSchemaStatisticsExtractor.HasIndex`.
    #[must_use]
    pub fn has_index(&self, name: &str) -> bool {
        !self.filter(INDEX_NAME, name)
    }

    /// Go `hasPredicates`: whether a predicate was extracted for one of
    /// `col_names`.
    fn has_predicates(&self, col_names: &[&str]) -> bool {
        col_names.iter().any(|col_name| {
            self.col_predicates.get(*col_name).is_some_and(|values| !values.is_empty())
                || self.cols_regexp.get(*col_name).is_some_and(|regs| !regs.is_empty())
        })
    }

    /// Go `onlySchemaOrTableColPredicates`.
    #[must_use]
    pub fn only_schema_or_table_col_predicates(&self) -> bool {
        self.col_predicates.keys().all(|col_name| matches!(col_name.as_str(), TABLE_NAME | TABLE_SCHEMA | "table_catalog"))
    }

    /// Go `InfoSchemaColumnsExtractor.ListTables`: the tables of `schema` the
    /// predicates name, else every one of them.
    ///
    /// # Errors
    /// The store's, reading the tables' metadata.
    pub fn list_tables(&self, schema: &CiString, is: &SessionExtendedInfoSchema) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
        let schemas = std::slice::from_ref(schema);
        let column = self.extractable_columns.table;
        let mut table_names = self.get_schema_object_names(column);
        if table_names.is_empty() {
            return self.list_tables_for_each_schema(is, schemas);
        }
        self.filter_schema_object_by_regexp(column, &mut table_names, |name| name.original().to_owned());
        find_table_and_schema_by_name(is, schemas, &table_names)
    }

    /// Go `InfoSchemaColumnsExtractor.ListColumns`: the unhidden columns of
    /// `table` the predicates name, each with its place among the unhidden
    /// ones.
    #[must_use]
    pub fn list_columns(&self, table: &TableInfo) -> Vec<(GoShared<ColumnInfo>, i64)> {
        table
            .columns
            .iter_deref()
            .filter(|column| !column.read().hidden)
            .zip(1..)
            .filter(|(column, _)| self.names_object(COLUMN_NAME, column.read().name.lowercase()))
            .collect()
    }

    /// Go `InfoSchemaTiDBIndexUsageExtractor.ListIndexes`: the lower-case name
    /// and the ID of each index of `table` the predicates name. The integer
    /// primary key is index 0.
    #[must_use]
    pub fn list_indexes(&self, table: &TableInfo) -> Vec<(String, i64)> {
        table
            .pk_is_handle
            .then(|| (PRIMARY_KEY_NAME.to_owned(), 0))
            .into_iter()
            .chain(table.indices.iter_deref().map(|index| {
                let index = index.read();
                (index.name.lowercase().to_owned(), index.id)
            }))
            .filter(|(name, _)| self.names_object(INDEX_NAME, name))
            .collect()
    }

    /// This extractor listing by other columns.
    fn with_columns(&self, extractable_columns: ExtractableCols) -> Self {
        Self { extractable_columns, ..self.clone() }
    }

    /// Go `HasTablePredicates`, for the dependencies' base table.
    #[must_use]
    pub fn has_table_predicates(&self) -> bool {
        self.has_predicates(&[TABLE_SCHEMA, TABLE_NAME, TABLE_ID])
    }

    /// Go `HasMLogPredicates`. `TIDB_MLOGS` lists the logs themselves, whose
    /// schema is its `TABLE_SCHEMA`.
    #[must_use]
    pub fn has_mlog_predicates(&self) -> bool {
        self.has_predicates(&[MLOG_NAME, MLOG_ID])
            || self.kind == InfoSchemaExtractorKind::TiDBMLogs && self.has_predicates(&[TABLE_SCHEMA])
    }

    /// Go `HasMViewPredicates`.
    #[must_use]
    pub fn has_mview_predicates(&self) -> bool {
        self.has_predicates(&[MVIEW_SCHEMA, MVIEW_NAME, MVIEW_ID])
    }

    /// Go `HasBaseTablePredicates`.
    #[must_use]
    pub fn has_base_table_predicates(&self) -> bool {
        self.has_predicates(&[BASE_TABLE_SCHEMA, BASE_TABLE_NAME, BASE_TABLE_ID])
    }

    /// Go `InfoSchemaTiDBMLogsExtractor.ListSchemasAndTablesByBase`: the logs
    /// of the base tables the predicates name, each with its base table.
    ///
    /// # Errors
    /// The store's, reading the tables' metadata.
    pub fn list_schemas_and_tables_by_base(&self, is: &SessionExtendedInfoSchema) -> Result<Vec<(SchemaAndTable, SchemaAndTable)>, ClusterCatalogError> {
        let base_extractor = self.with_columns(ExtractableCols {
            schema: BASE_TABLE_SCHEMA,
            table: BASE_TABLE_NAME,
            table_id: BASE_TABLE_ID,
            partition_id: "",
        });
        let mut listed = Vec::new();
        let mut seen = HashSet::new();
        for (base_schema, base) in base_extractor.list_schemas_and_tables(is)? {
            let mlog_id = base.read().materialized_view_base.as_ref().map_or(0, |info| info.read().mlog_id);
            if mlog_id == 0 || seen.contains(&mlog_id) {
                continue;
            }
            let Some(mlog) = is.table_info_by_id(mlog_id).filter(|mlog| mlog.read().materialized_view_log.is_some()) else {
                continue;
            };
            let Some(schema) = is.schema_by_table(&mlog.read()).map(|schema| schema.read().name.clone()) else {
                continue;
            };
            seen.insert(mlog_id);
            listed.push(((schema, mlog), (base_schema, base)));
        }
        listed.sort_by_cached_key(|(mlog, _)| schema_and_table_key(mlog));
        Ok(listed)
    }

    /// Go `ListSchemasAndTablesByMLog`: the base tables, with materialized
    /// views, of the logs the predicates name.
    ///
    /// # Errors
    /// The store's, reading the tables' metadata.
    pub fn list_schemas_and_tables_by_mlog(&self, is: &SessionExtendedInfoSchema) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
        let mlogs = self
            .with_columns(ExtractableCols { table: MLOG_NAME, table_id: MLOG_ID, ..ExtractableCols::default() })
            .list_schemas_and_tables(is)?;
        let base_ids = mlogs.iter().filter_map(|(_, mlog)| mlog.read().materialized_view_log.as_ref().map(|info| info.read().base_table_id));
        Ok(base_tables_with_mviews(is, base_ids))
    }

    /// Go `ListSchemasAndTablesByMView`: the base tables of the materialized
    /// views the predicates name.
    ///
    /// # Errors
    /// The store's, reading the tables' metadata.
    pub fn list_schemas_and_tables_by_mview(&self, is: &SessionExtendedInfoSchema) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
        let mviews = self
            .with_columns(ExtractableCols { schema: MVIEW_SCHEMA, table: MVIEW_NAME, table_id: MVIEW_ID, partition_id: "" })
            .list_schemas_and_tables(is)?;
        let base_ids = mviews
            .iter()
            .filter_map(|(_, mview)| mview.read().materialized_view.as_ref().map(|info| info.read().base_table_ids.iter().copied().collect::<Vec<_>>()))
            .flatten();
        Ok(base_tables_with_mviews(is, base_ids))
    }

    /// Whether the base-table predicates of `TIDB_MLOGS` leave out a log of
    /// `schema`.`name`, by Go's `Filter`.
    #[must_use]
    pub fn filter_base_table(&self, schema: &str, name: &str, id: i64) -> bool {
        self.filter(BASE_TABLE_SCHEMA, schema) || self.filter(BASE_TABLE_NAME, name) || self.filter(BASE_TABLE_ID, &id.to_string())
    }

    /// Go `filterMViewDependencyByMViewPredicates`.
    #[must_use]
    pub fn filter_mview_dependency_by_mview_predicates(&self, schema: &str, name: &str, id: i64) -> bool {
        self.filter(MVIEW_SCHEMA, schema) || self.filter(MVIEW_NAME, name) || self.filter(MVIEW_ID, &id.to_string())
    }

    /// Go `filterMViewDependencyByMLogPredicates`.
    #[must_use]
    pub fn filter_mview_dependency_by_mlog_predicates(&self, name: &str, id: i64) -> bool {
        self.filter(MLOG_NAME, name) || self.filter(MLOG_ID, &id.to_string())
    }
}

/// The tables of `base_ids` that have materialized views, once each and in
/// name order.
fn base_tables_with_mviews(is: &SessionExtendedInfoSchema, base_ids: impl Iterator<Item = i64>) -> Vec<SchemaAndTable> {
    let mut seen = HashSet::new();
    let mut listed = Vec::new();
    for base_id in base_ids {
        if base_id == 0 || seen.contains(&base_id) {
            continue;
        }
        let Some(base) = is.table_info_by_id(base_id) else { continue };
        if base.read().materialized_view_base.as_ref().is_none_or(|info| info.read().mview_ids.is_empty()) {
            continue;
        }
        let Some(schema) = is.schema_by_table(&base.read()).map(|schema| schema.read().name.clone()) else {
            continue;
        };
        seen.insert(base_id);
        listed.push((schema, base));
    }
    sort_schema_and_tables(&mut listed);
    listed
}

/// Go `findTablesByID`: the tables of `table_ids`, each with one of
/// `table_names` when there are any.
fn find_tables_by_id(is: &SessionExtendedInfoSchema, table_ids: &[CiString], table_names: &[CiString]) -> Vec<GoShared<TableInfo>> {
    let mut tables = Vec::new();
    for id in parse_ids(table_ids) {
        tables.extend(is.table_info_by_id(id).filter(|table| {
            let table = table.read();
            table.temp_table_type != TempTableType::LOCAL && has_name(table_names, &table)
        }));
    }
    tables
}

/// Go `findTablesByPartID`: the tables that own the partitions of `part_ids`,
/// each once.
fn find_tables_by_part_id(is: &SessionExtendedInfoSchema, part_ids: &[CiString], table_names: &[CiString]) -> Vec<GoShared<TableInfo>> {
    let mut seen = HashSet::new();
    let mut tables = Vec::new();
    for id in parse_ids(part_ids) {
        tables.extend(is.find_table_info_by_partition_id(id).filter(|table| {
            let table = table.read();
            has_name(table_names, &table) && seen.insert(table.id)
        }));
    }
    tables
}

fn has_name(table_names: &[CiString], table: &TableInfo) -> bool {
    table_names.is_empty() || table_names.iter().any(|name| name.lowercase() == table.name.lowercase())
}

/// Go `parseIDs`, each ID once.
fn parse_ids(ids: &[CiString]) -> Vec<i64> {
    let mut ids: Vec<i64> = ids.iter().filter_map(|id| id.lowercase().parse().ok()).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Go `findTableAndSchemaByName`.
fn find_table_and_schema_by_name(is: &SessionExtendedInfoSchema, schemas: &[CiString], table_names: &[CiString]) -> Result<Vec<SchemaAndTable>, ClusterCatalogError> {
    let mut listed = Vec::with_capacity(table_names.len());
    for schema in schemas {
        listed.extend(
            is.table_infos_by_names(schema.lowercase(), table_names)?
                .into_iter()
                .filter(|table| table.read().temp_table_type != TempTableType::LOCAL)
                .map(|table| (schema.clone(), table)),
        );
    }
    sort_schema_and_tables(&mut listed);
    Ok(listed)
}

fn sort_schema_and_tables(listed: &mut [SchemaAndTable]) {
    listed.sort_by_cached_key(schema_and_table_key);
}

fn schema_and_table_key((schema, table): &SchemaAndTable) -> (String, String) {
    (schema.lowercase().to_owned(), table.read().name.lowercase().to_owned())
}

/// Go `extractStrTableInfo`.
fn extract_str_table_info(table: &GoShared<TableInfo>) -> String {
    table.read().name.original().to_owned()
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tidb_infoschema::infoschema_v2::{CachedTable, Data, TableLoader};
    use tidb_model::{ColumnInfo, SchemaState};

    use super::*;

    const DB_ID: i64 = 1;

    /// The metadata of tables `t10`…`t59`, and which were read.
    #[derive(Default)]
    struct Loader(Mutex<Vec<i64>>);

    impl TableLoader for Loader {
        fn load_table(&self, _db_id: i64, table_id: i64, _ts: u64) -> Result<CachedTable, ClusterCatalogError> {
            self.0.lock().unwrap().push(table_id);
            let column = ColumnInfo {
                id: 1,
                name: CiString::new("a"),
                state: SchemaState::PUBLIC,
                field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                ..Default::default()
            };
            let info = TableInfo {
                id: table_id,
                db_id: DB_ID,
                name: CiString::new(format!("t{table_id}")),
                state: SchemaState::PUBLIC,
                columns: vec![column].into(),
                ..Default::default()
            };
            let ids = tidb_table::table_from_meta::LocalTableAutoIds::default();
            let auto_id = tidb_table::table_from_meta::AutoIdSource::In { db_id: DB_ID, ids: &ids };
            let table = tidb_table::table_from_meta::cluster_table(&info, &auto_id).unwrap();
            let info = table.meta();
            Ok(CachedTable { info, table: Arc::new(tidb_infoschema::TableEntry::Kv(Arc::new(table))), size: 1 })
        }

        fn list_tables(&self, _db_id: i64, _ts: u64) -> Result<Vec<GoShared<TableInfo>>, ClusterCatalogError> {
            panic!("a query that names its tables lists no schema")
        }
    }

    /// Go `findTableAndSchemaByName` and `findSchemasForTables`: a reader
    /// whose predicates name its tables reads the metadata of those alone,
    /// however many the schema holds.
    #[test]
    fn named_tables_are_the_only_ones_loaded() {
        let loader = Arc::new(Loader::default());
        let db = tidb_model::db::DBInfo {
            id: DB_ID,
            name: CiString::new("Db"),
            state: SchemaState::PUBLIC,
            table_name2id: Some(GoShared::new((10..60).map(|id| (format!("t{id}"), id)).collect())),
            ..Default::default()
        };
        let mut is = SessionExtendedInfoSchema::init_with_db_infos(vec![GoShared::new(db)], vec![], vec![], 2);
        is.set_schema_ts(42);
        is.init_with_db_infos_v2(Arc::new(Data::new()), loader.clone(), 0);
        let list = |predicates: &[(&str, &[&str])]| {
            let mut ex = InfoSchemaBaseExtractor::new(InfoSchemaExtractorKind::Tables);
            for (column, values) in predicates {
                ex.col_predicates.insert((*column).to_owned(), values.iter().map(|value| (*value).to_owned()).collect());
            }
            let listed = ex.list_schemas_and_tables(&is).unwrap();
            let names: Vec<String> = listed.iter().map(|(schema, table)| format!("{}.{}", schema.original(), table.read().name.original())).collect();
            let mut loaded = std::mem::take(&mut *loader.0.lock().unwrap());
            loaded.sort_unstable();
            loaded.dedup();
            (names, loaded)
        };
        assert_eq!(
            list(&[("table_schema", &["db"]), ("table_name", &["t42", "t17", "nope"])]),
            (vec!["Db.t17".to_owned(), "Db.t42".to_owned()], vec![17, 42])
        );
        assert_eq!(list(&[("tidb_table_id", &["23"])]), (vec!["Db.t23".to_owned()], vec![23]));
        assert_eq!(list(&[("table_schema", &["other"]), ("table_name", &["t42"])]), (vec![], vec![]));
    }
}
