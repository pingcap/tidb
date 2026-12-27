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

//! The planner's view of the schema image: Go's `PlanBuilder` reads the
//! infoschema through `table.Table` metadata only, never storage. This is
//! that projection of a [`SessionExtendedInfoSchema`], and the privilege and hypothetical-index
//! state a statement's planning adds to it.

use tidb_model::TableInfoHolder;
use crate::table_source::SourceView;
use crate::*;

use tidb_sessionctx::{SessionPrivilegeCheck, ViewDefinerPrivilegeCheck};
use tidb_variable::MdlRelatedTableRecorder;

/// The planner image's maps by (database, table): read on every name
/// resolution, so hashed with foldhash rather than std's SipHash.
type KeyMap<V> = HashMap<CatalogTableKey, V, foldhash::fast::FixedState>;


/// An owned snapshot of the catalog fields Go's logical [`PlanBuilder`]
/// reads. The executor catalog owns storage handles and mutable row state;
/// the planner must see only immutable table/view metadata.
pub struct PlannerCatalog {
    current_database: String,
    view: Arc<PlannerSchemaView>,
    latest_index_schema: Option<Arc<crate::table_source::LatestIndexSchema>>,
    /// Go `InfoSchema.SchemaMetaVersion()` of the statement's schema.
    schema_meta_version: u64,
    /// Go `SessionVars.HypoIndexes`, present only for an `EXPLAIN`.
    hypo_indexes: Option<Arc<tidb_variable::hypo_index::HypoIndexes>>,
    /// Go `SessionVars.HypoTiFlashReplicas`, present only for an `EXPLAIN`.
    hypo_tiflash_replicas: Option<Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>>,
    /// A `HYPO_INDEX` hint in a statement that is no EXPLAIN.
    hypo_index_hint_outside_explain: bool,
    /// The table ids the open transaction has staged writes under, which Go
    /// reads through `Context.HasDirtyContent` (`tableHasDirtyContent`).
    dirty_tables: tidb_kv::staged_writes::DirtyTableIds,
    /// Go's privilege manager as the planner sees it (`pm.RequestVerificationWithUser`).
    privilege_verifier: Option<DefinerVerifier>,
    /// The statement's metadata-lock map, which `buildDataSource` fills.
    mdl_related_table: Option<MdlRelatedTableRecorder>,
    /// The statement's `StmtCtx.RelatedTableIDs`, which `buildDataSource`
    /// fills.
    related_table_ids: Option<MdlRelatedTableRecorder>,
    /// Go `infoSchema`'s masking policy cache, shared with the schema.
    masking_policies: Option<Arc<crate::masking_policy::MaskingPolicyCache>>,
    /// Go `SessionExtendedInfoSchema.mdlPolicySchemas`: the policy caches of
    /// the tables a transaction took from a newer schema, by table ID.
    mdl_policy_schemas: Vec<(i64, Arc<crate::masking_policy::MaskingPolicyCache>)>,
}

/// [`crate::table_source::PrivilegeVerifier`] over the
/// session's privilege closures.
pub struct DefinerVerifier {
    definer: ViewDefinerPrivilegeCheck,
    session: Option<SessionPrivilegeCheck>,
}

impl crate::table_source::PrivilegeVerifier for DefinerVerifier {
    fn verify_with_user(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
        column: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> bool {
        (self.definer)(user, host, database, table, column, privilege)
    }

    fn request_verification(
        &self,
        database: &str,
        table: &str,
        column: &str,
        privilege: tidb_mysql::PrivilegeType,
    ) -> bool {
        self.session
            .as_ref()
            .is_none_or(|check| check(database, table, column, privilege))
    }
}

impl PlannerCatalog {
    /// The statement's transaction state: which tables it has already
    /// written, so the planner reads them through a `UnionScan`.
    ///
    /// Go's `HasDirtyContent` reads the transaction's membuffer, so only a
    /// statement inside an open transaction can see a table as dirty; an
    /// autocommit statement starts from a clean one.
    #[must_use]
    pub fn with_dirty_tables(mut self, dirty_tables: impl Into<tidb_kv::staged_writes::DirtyTableIds>) -> Self {
        self.dirty_tables = dirty_tables.into();
        self
    }

    /// Go asks `privilege.GetPrivilegeManager(b.ctx)` while it expands a
    /// `SQL SECURITY DEFINER` view; a session that enforces no privileges has
    /// no manager and verifies nothing.
    #[must_use]
    pub fn with_privilege_verifier(
        mut self,
        definer: Option<ViewDefinerPrivilegeCheck>,
        session: Option<SessionPrivilegeCheck>,
    ) -> Self {
        self.privilege_verifier = definer.map(|definer| DefinerVerifier { definer, session });
        self
    }

    /// The statement's `GetRelatedTableForMDL()`, which the planner fills as it
    /// resolves each stored table, a view's body included.
    #[must_use]
    pub fn with_related_tables_for_mdl(mut self, recorder: Option<MdlRelatedTableRecorder>) -> Self {
        self.mdl_related_table = recorder;
        self
    }

    /// The statement's `StmtCtx.RelatedTableIDs`, which the planner fills
    /// with every object it resolves, a view's body included.
    #[must_use]
    pub fn with_related_table_ids(mut self, recorder: Option<MdlRelatedTableRecorder>) -> Self {
        self.related_table_ids = recorder;
        self
    }

    /// Go reads `SessionVars.HypoIndexes` and `HypoTiFlashReplicas` only
    /// under `StmtCtx.InExplainStmt` (`getPossibleAccessPaths`,
    /// `UsedHypoTiFlashReplicas`), so only an EXPLAIN's source carries them.
    #[must_use]
    pub fn with_explain_hypo_state(
        mut self,
        hypo_indexes: Option<Arc<tidb_variable::hypo_index::HypoIndexes>>,
        hypo_tiflash_replicas: Option<Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>>,
    ) -> Self {
        self.hypo_indexes = hypo_indexes;
        self.hypo_tiflash_replicas = hypo_tiflash_replicas;
        self
    }

    /// The statement carries a `HYPO_INDEX` hint and is no EXPLAIN: each data
    /// source warns about it.
    #[must_use]
    pub fn with_hypo_index_hint_outside_explain(mut self) -> Self {
        self.hypo_index_hint_outside_explain = true;
        self
    }
}

/// Whether `database`.`name` is one of the virtual tables Go serves as a
/// memory table: every `information_schema` table and the predefined
/// `performance_schema` ones.
/// Go `infoschema.IsClusterTableByName` and `buildTableMeta`: a CLUSTER_*
/// table (and `tiflash_replica`, which reads from the DDL owner) is not a
/// `LogicalMemTable`; `buildDataSource` plans it as a table whose scan runs
/// on the TiDB store. Only `CLUSTER_SLOW_QUERY` has a primary key, and
/// because its `time` column is not an integer, Go makes it a COMMON handle.
fn mark_cluster_table(
    table: &mut crate::table_source::SourceTable,
    database: &str,
    name: &str,
) {
    if !database.go_lower_eq(crate::infoschema_meta::INFORMATION_SCHEMA)
        || !crate::infoschema_meta::is_cluster_table_by_name(name)
    {
        return;
    }
    table.is_memory_table = false;
    table.is_cluster_table = true;
    if !table.table_name().go_lower_eq("CLUSTER_SLOW_QUERY") {
        return;
    }
    let Some(offset) = table.columns.iter().position(|column| {
        column
            .read()
            .field_type
            .has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY)
    }) else {
        return;
    };
    table.set_is_common_handle(true);
    table.set_common_handle_version(1);
    let primary = vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
        name: tidb_ast::CiString::new("primary"),
        table: tidb_ast::CiString::new(table.table_name()),
        columns: vec![tidb_model::IndexColumn {
            name: table.columns[offset].read().name.clone(),
            offset: offset as i64,
            length: tidb_datatype::UNSPECIFIED_LENGTH,
            ..tidb_model::IndexColumn::default()
        }]
        .into(),
        state: tidb_model::SchemaState::PUBLIC,
        unique: true,
        primary: true,
        ..tidb_model::IndexInfo::default()
    })];
    table.set_table_indices(primary);
}

/// Whether `database`.`name` is a memory table of a virtual schema
/// (`INFORMATION_SCHEMA`, `PERFORMANCE_SCHEMA`, `METRICS_SCHEMA`).
pub fn is_virtual_schema_table(database: &str, name: &str) -> bool {
    database.go_lower_eq(crate::infoschema_meta::INFORMATION_SCHEMA)
        || database.go_lower_eq(crate::metricsschema::METRICS_SCHEMA)
        || (database.go_lower_eq("performance_schema")
            && crate::virtual_tables::virtual_table(database, name).is_some())
}

/// The planner's view of one schema image: the position Go's immutable
/// `infoschema.InfoSchema` holds. Go builds it once per schema version and
/// every statement plans against the shared value; this tier builds it once
/// per catalog metadata version (the same epoch, see
/// [`SessionExtendedInfoSchema::metadata_version`]) and hands every statement the same `Arc`,
/// rather than converting every column of every table per statement.
///
/// Under InfoSchema V2 the image holds only the eagerly built objects (the
/// memory schemas and the session's local temporary tables); a stored table
/// resolves through the statement's [`LazyPlannerSchema`], which converts
/// only what the statement names, as Go's `infoschemaV2.TableByName` reads
/// through the bounded table cache rather than a whole-schema map.
#[derive(Debug)]
pub struct PlannerSchemaView {
    image: Arc<PlannerSchemaImage>,
    pub(crate) lazy: Option<LazyPlannerSchema>,
    /// On an image's shared view under V2: the view with a lazy layer that
    /// statements share (see [`crate::SessionExtendedInfoSchema::planner_schema_view`]).
    shared_lazy: arc_swap::ArcSwapOption<PlannerSchemaView>,
}

/// How many stored tables a shared lazy layer converts before statements
/// move to a fresh one, so the conversions it keeps alive stay bounded.
pub(crate) const SHARED_LAZY_TABLES: usize = 256;

impl std::ops::Deref for PlannerSchemaView {
    type Target = PlannerSchemaImage;

    fn deref(&self) -> &PlannerSchemaImage {
        &self.image
    }
}

/// The eagerly built part of [`PlannerSchemaView`], shared by every
/// statement planning against the same catalog image.
#[derive(Debug, Default)]
pub struct PlannerSchemaImage {
    databases: std::collections::HashSet<String>,
    tables: KeyMap<crate::table_source::SourceTable>,
    memory: Arc<MemoryPlannerTables>,
    views: KeyMap<SourceView>,
    /// The sequences (Go `TableInfo.IsSequence()`), which a FROM reads as a
    /// one-row dual and so carry no planner table.
    sequences: KeyMap<(String, i64)>,
    /// The same image with the session's local temporary tables detached
    /// (Go `temptable.DetachLocalTemporaryTableInfoSchema`), present only
    /// while one is attached.
    detached: Option<Arc<PlannerSchemaImage>>,
}

impl PlannerSchemaImage {
    /// The eagerly built table under `key`, a memory table included.
    #[must_use]
    pub fn table(&self, key: &CatalogTableKey) -> Option<&crate::table_source::SourceTable> {
        self.table_by(&key.database, &key.table)
    }

    /// [`Self::table`] probed with borrowed lower-case names.
    #[must_use]
    pub fn table_by(&self, database: &str, table: &str) -> Option<&crate::table_source::SourceTable> {
        let key = &(database, table) as &dyn crate::CatalogTableKeyRef;
        self.tables.get(key).or_else(|| self.memory.get(database, table))
    }

    /// How many tables the image names, memory tables included.
    #[must_use]
    pub fn table_count(&self) -> usize {
        self.tables.len() + self.memory.names().count()
    }

    /// Whether two images share one set of memory tables (one per set of
    /// memory databases).
    #[doc(hidden)]
    #[must_use]
    pub fn shares_memory_tables_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.memory, &other.memory) && self.memory.names().next().is_some()
    }

    fn holds(&self, key: &CatalogTableKey) -> bool {
        self.tables.contains_key(key)
            || self.memory.stored(&key.database, &key.table).is_some()
            || self.views.contains_key(key) || self.sequences.contains_key(key)
    }

    fn is_empty(&self) -> bool {
        self.tables.is_empty() && self.memory.names().next().is_none() && self.views.is_empty() && self.sequences.is_empty()
    }
}

/// The memory schemas' tables (`information_schema`, `metrics_schema`,
/// `performance_schema`'s virtual tables). There are hundreds, and a
/// statement names a few at most, so each is converted when it is first
/// planned. DDL never changes them: every schema version that shares their
/// databases shares these conversions too.
#[derive(Debug, Default)]
pub(crate) struct MemoryPlannerTables {
    /// The memory databases under their catalog keys, in catalog order.
    databases: Vec<(String, Arc<Database>)>,
    converted: infoschema_v2::BorrowCache<CatalogTableKey, crate::table_source::SourceTable>,
    /// Every table's lower-case names, sorted: what [`Self::table_id`]
    /// numbers the tables without an ID of their own by.
    sorted_names: std::sync::OnceLock<Vec<(String, String)>>,
}

impl MemoryPlannerTables {
    /// The stored form of a memory table under its lower-case names.
    fn stored(&self, database: &str, table: &str) -> Option<(&Database, &Arc<crate::TableCommon>)> {
        let (_, database) = self.databases.iter().find(|(key, _)| key == database)?;
        match database.tables.get(table).map(|entry| &**entry) {
            Some(TableEntry::Kv(stored)) if is_virtual_schema_table(&database.name(), table) => Some((database, stored)),
            _ => None,
        }
    }

    /// The database and table key of every memory table.
    fn names(&self) -> impl Iterator<Item = (&Database, &str)> {
        self.databases.iter().flat_map(|(_, database)| {
            let database_name = database.name();
            database.tables.iter().filter_map(move |(table, entry)| {
                (matches!(&**entry, TableEntry::Kv(_)) && is_virtual_schema_table(&database_name, table))
                    .then_some((&**database, table.as_str()))
            })
        })
    }

    /// The planner's form of a memory table.
    ///
    /// Go plans every `information_schema` and `performance_schema` table as
    /// a memory table (`buildDataSource`'s `LogicalMemTable`). The stored
    /// objects carry the schema SHOW and DESCRIBE answer from; a plan reads
    /// one through a `MemTableScan` of the rows the session generates for the
    /// statement.
    fn get(&self, database_key: &str, table_key: &str) -> Option<&crate::table_source::SourceTable> {
        if let Some((_, converted)) = self.converted.get_by_strs(database_key, table_key) {
            return Some(converted);
        }
        let (database, stored) = self.stored(database_key, table_key)?;
        let db_name = database.name();
        let table_name = if db_name.go_lower_eq(crate::infoschema_meta::INFORMATION_SCHEMA) {
            crate::infoschema_meta::canonical_table_name(table_key)
                .map_or_else(|| table_key.to_owned(), str::to_owned)
        } else {
            stored.name().clone()
        };
        let table_id = match stored.table_id() {
            0 => self.table_id(&db_name, table_key),
            id => id,
        };
        let columns = stored
            .shared_columns()
            .iter()
            .enumerate()
            .map(|(offset, column)| {
                let column = column.read();
                memory_column(offset, column.name.original(), &column.field_type)
            })
            .collect();
        let mut source_table = crate::table_source::SourceTable {
            is_memory_table: true,
            db_name,
            physical_table_id: table_id,
            columns: Arc::new(columns),
            ..crate::table_source::SourceTable::default()
        };
        // A memory table has no stored `TableInfo`; the one
        // `attach_resolve_metadata` synthesizes carries these.
        source_table.set_table_id(table_id);
        source_table.set_table_name(table_name);
        mark_cluster_table(&mut source_table, &database.name(), table_key);
        source_table.attach_resolve_metadata(database.info.clone(), None);
        let key = CatalogTableKey { database: database_key.to_owned(), table: table_key.to_owned() };
        Some(self.converted.insert(key, source_table).1)
    }

    /// The ID of a memory table stored without one: Go's `TableInfo.ID` where
    /// the schema has one (`information_schema`'s `tableIDMap`), and otherwise
    /// a negative ID fixed by its schema and name, since two views of one
    /// catalog must agree on which table an ID names.
    fn table_id(&self, database: &str, table: &str) -> i64 {
        if database.go_lower_eq(crate::infoschema_meta::INFORMATION_SCHEMA) {
            if let Some(id) = crate::infoschema_meta::memory_table_id(table) {
                return id;
            }
        }
        let names = self.sorted_names.get_or_init(|| {
            let mut names: Vec<_> =
                self.names().map(|(database, table)| (database.name().go_to_lower(), table.go_to_lower())).collect();
            names.sort_unstable();
            names
        });
        -1 - names.binary_search(&(database.go_to_lower(), table.go_to_lower())).map_or(0, |index| index as i64)
    }
}

#[derive(Debug)]
enum LazySource {
    Table(crate::table_source::SourceTable),
    View(SourceView),
    /// The sequence's name and Go `TableInfo.ID`.
    Sequence(String, i64),
}
#[derive(Debug)]
/// A stored object converted for planning, with the V2 table-cache key of
/// the table it came from (none for the special schemas, which V2 holds
/// outside its cache).
struct LazyEntry {
    source: LazySource,
    cache_key: Option<infoschema_v2::TableCacheKey>,
}

#[derive(Debug)]
pub(crate) struct LazyPlannerSchema {
    source: infoschema_v2::InfoSchemaV2,
    entries: infoschema_v2::BorrowCache<CatalogTableKey, LazyEntry>,
    /// How many tables `entries` has converted.
    pub(crate) converted: std::sync::atomic::AtomicUsize,
}
impl LazyPlannerSchema {
    fn new(source: infoschema_v2::InfoSchemaV2) -> Self {
        Self { source, entries: Default::default(), converted: Default::default() }
    }
    fn get_by_strs(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Option<&LazySource>, cluster_catalog::ClusterCatalogError> {
        self.source.keep_alive();
        if let Some((_, entry)) = self.entries.get_by_strs(database, table) {
            // Go plans each statement with `TableByName`, which reads the V2
            // table cache: the converted table is reused while the cache
            // holds it (the lookup marks it, as Go's does), and a table the
            // cache dropped goes through Go's load again, which may fail
            // as Go's does (its snapshot may be gone).
            if let Some(key) = &entry.cache_key {
                if !self.source.table_cached_by_name(key) {
                    self.source.table_by_name(database, table, None)?;
                }
            }
            return Ok(Some(&entry.source));
        }
        let Some(item) = self.source.table_item_by_name(database, table) else {
            return Ok(None);
        };
        let cache_key = (!infoschema_v2::is_special_db(item.db_name.lowercase())).then(|| infoschema_v2::TableCacheKey {
            table_id: item.table_id,
            schema_version: item.schema_version,
        });
        let entry = self.source.table_by_name(database, table, None)?;
        // Go `tryLockMDLAndUpdateSchemaIfNecessary`: a loaded table in
        // an intermediate DDL state is not visible to SQL planning.
        if entry.info.read().state != tidb_model::SchemaState::PUBLIC {
            return Ok(None);
        }
        let db = self
            .source
            .schema_by_name(database)
            .expect("table identity owns its schema");
        let value = match entry.table.as_ref() {
            TableEntry::Kv(table) => {
                LazySource::Table(kv_source_table(table, db.read().name.original(), db.clone()))
            }
            TableEntry::View(view) => LazySource::View(source_view(db.clone(), view)),
            TableEntry::Sequence(sequence) => {
                LazySource::Sequence(sequence.name.clone(), sequence.id)
            }
        };
        self.converted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let key = CatalogTableKey { database: database.to_owned(), table: table.to_owned() };
        let (_, entry) = self.entries.insert(key, LazyEntry { source: value, cache_key });
        Ok(Some(&entry.source))
    }
    fn get(
        &self,
        key: &CatalogTableKey,
    ) -> Result<Option<&LazySource>, cluster_catalog::ClusterCatalogError> {
        self.get_by_strs(&key.database, &key.table)
    }
}
/// What the planner reads of view `info` of schema `db`.
fn source_view(
    db: tidb_model::GoShared<tidb_model::DBInfo>,
    info: &tidb_model::GoShared<tidb_model::TableInfo>,
) -> SourceView {
    let table = info.read();
    let view = table.view.as_ref().expect("a view entry holds a view").read();
    let definer = view.definer.as_deref();
    let db_name = db.read().name.original().to_owned();
    SourceView {
        db_name,
        view_name: table.name.original().to_owned(),
        select_sql: view.select_stmt.clone(),
        table_id: table.id,
        columns: table
            .present_cols()
            .iter()
            .enumerate()
            .map(|(offset, column)| {
                let column = column.read();
                memory_column(offset, column.name.original(), &column.field_type)
            })
            .collect(),
        definer_user: definer.map(|definer| definer.username.clone()).unwrap_or_default(),
        definer_host: definer.map(|definer| definer.hostname.clone()).unwrap_or_default(),
        security_definer: view.security == tidb_ast::ViewSecurity::DEFINER,
        db_info: Some(db),
        table_info: Some(info.clone()),
        ..SourceView::default()
    }
}
impl PlannerSchemaView {
    #[cfg(test)]
    pub(crate) fn shares_image_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.image, &other.image)
    }
    /// The image with the session's local temporary tables detached (Go
    /// `DetachLocalTemporaryTableInfoSchema`); the lazy stored tables are
    /// the same either way.
    fn detached(&self) -> &PlannerSchemaImage {
        self.image.detached.as_deref().unwrap_or(&self.image)
    }
    /// The stored object the lazy layer resolves, unless the image already
    /// holds an object under the name: a local temporary table hides a stored
    /// view or sequence of its name (Go's `SessionExtendedInfoSchema` answers
    /// `TableByName` from `LocalTemporaryTables` first).
    fn lazy_source(&self, image: &PlannerSchemaImage, key: &CatalogTableKey) -> Option<&LazySource> {
        if image.holds(key) {
            return None;
        }
        self.lazy.as_ref()?.get(key).ok()?
    }
    fn ensure_loaded(&self, image: &PlannerSchemaImage, key: &CatalogTableKey) -> Result<(), tidb_terror::MysqlError> {
        if image.holds(key) { return Ok(()); }
        if let Some(lazy) = &self.lazy { lazy.get(key).map_err(|e| e.to_mysql_error())?; }
        Ok(())
    }
    fn lower_cow(s: &str) -> std::borrow::Cow<'_, str> {
        if s.bytes().all(|b| b.is_ascii() && !b.is_ascii_uppercase()) {
            std::borrow::Cow::Borrowed(s)
        } else {
            std::borrow::Cow::Owned(s.go_to_lower())
        }
    }

    /// The object `db`.`table` names when it is of one kind: `held` reads
    /// that kind off the image and `loaded` off an object loaded on demand.
    fn try_find_in<'a, T>(
        &'a self,
        image: &'a PlannerSchemaImage,
        db: &str,
        table: &str,
        held: impl FnOnce(&'a PlannerSchemaImage, &str, &str) -> Option<&'a T>,
        loaded: impl FnOnce(&'a LazySource) -> Option<&'a T>,
    ) -> Result<Option<&'a T>, tidb_terror::MysqlError> {
        let db_l = Self::lower_cow(db);
        let tbl_l = Self::lower_cow(table);
        if !image.is_empty() {
            if let Some(object) = held(image, &db_l, &tbl_l) {
                return Ok(Some(object));
            }
            let key = &(db_l.as_ref(), tbl_l.as_ref()) as &dyn crate::CatalogTableKeyRef;
            if image.views.contains_key(key) || image.sequences.contains_key(key) || image.table_by(&db_l, &tbl_l).is_some() {
                return Ok(None);
            }
        }
        let Some(lazy) = &self.lazy else {
            return Ok(None);
        };
        let source = lazy.get_by_strs(&db_l, &tbl_l).map_err(|e| e.to_mysql_error())?;
        Ok(source.and_then(loaded))
    }

    fn try_find_table_in<'a>(
        &'a self,
        image: &'a PlannerSchemaImage,
        db: &str,
        table: &str,
    ) -> Result<Option<&'a crate::table_source::SourceTable>, tidb_terror::MysqlError> {
        self.try_find_in(image, db, table, PlannerSchemaImage::table_by, |source| match source {
            LazySource::Table(table) => Some(table),
            _ => None,
        })
    }

    fn try_find_view_in<'a>(
        &'a self,
        image: &'a PlannerSchemaImage,
        db: &str,
        table: &str,
    ) -> Result<Option<&'a SourceView>, tidb_terror::MysqlError> {
        self.try_find_in(
            image,
            db,
            table,
            |image, db, table| image.views.get(&(db, table) as &dyn crate::CatalogTableKeyRef),
            |source| match source {
                LazySource::View(view) => Some(view),
                _ => None,
            },
        )
    }

    fn find_table<'a>(&'a self, image: &'a PlannerSchemaImage, key: &CatalogTableKey) -> Option<&'a crate::table_source::SourceTable> {
        image.table(key).or_else(|| match self.lazy_source(image, key)? { LazySource::Table(table) => Some(table), _ => None })
    }
    fn find_view<'a>(&'a self, image: &'a PlannerSchemaImage, key: &CatalogTableKey) -> Option<&'a SourceView> {
        image.views.get(key).or_else(|| match self.lazy_source(image, key)? { LazySource::View(view) => Some(view), _ => None })
    }
    fn find_sequence(&self, key: &CatalogTableKey) -> Option<(&str, i64)> {
        self.image.sequences.get(key).map(|(name, id)| (name.as_str(), *id)).or_else(|| match self.lazy_source(&self.image, key)? { LazySource::Sequence(name, id) => Some((name.as_str(), *id)), _ => None })
    }
}

impl crate::table_source::TableSource for PlannerCatalog {
    fn try_find_table(&self, db: &str, table: &str) -> Result<Option<&crate::table_source::SourceTable>, tidb_terror::MysqlError> {
        self.view.try_find_table_in(&self.view.image, db, table)
    }
    fn try_find_view(&self, db: &str, table: &str) -> Result<Option<&SourceView>, tidb_terror::MysqlError> {
        self.view.try_find_view_in(&self.view.image, db, table)
    }
    fn try_find_table_ignoring_local_temporary(&self, db: &str, table: &str) -> Result<Option<&crate::table_source::SourceTable>, tidb_terror::MysqlError> {
        self.view.try_find_table_in(self.view.detached(), db, table)
    }

    fn current_database(&self) -> &str {
        &self.current_database
    }

    fn table_has_dirty_content(&self, table_ids: &[i64]) -> bool {
        table_ids.iter().any(|id| self.dirty_tables.contains(id))
    }

    fn find_table(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Option<&crate::table_source::SourceTable> {
        self.view
            .find_table(&self.view.image, &CatalogTableKey::new(db_name, table_name))
    }

    fn database_exists(&self, db_name: &str) -> bool {
        self.view.image.databases.contains(&db_name.go_to_lower())
    }

    fn latest_index_schema(&self) -> Option<&crate::table_source::LatestIndexSchema> {
        self.latest_index_schema.as_deref()
    }

    fn schema_meta_version(&self) -> u64 {
        self.schema_meta_version
    }

    fn known_without_masking_policies(&self) -> bool {
        self.masking_policies.iter().all(|cache| cache.loaded_without_policies())
            && self.mdl_policy_schemas.iter().all(|(_, source)| source.loaded_without_policies())
    }

    fn masking_policy_by_table_column(
        &self,
        table_id: i64,
        column_id: i64,
    ) -> Result<Option<tidb_model::MaskingPolicyInfo>, tidb_terror::MysqlError> {
        let cache = match self.mdl_policy_schemas.iter().find(|(id, _)| *id == table_id) {
            Some((_, source)) => source,
            None => match &self.masking_policies {
                Some(cache) => cache,
                None => return Ok(None),
            },
        };
        cache.masking_policy_by_table_column(&tidb_gocontext::Context::background(), table_id, column_id)
    }

    fn hypo_index_hint_outside_explain(&self) -> bool {
        self.hypo_index_hint_outside_explain
    }

    fn hypo_indexes(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Vec<tidb_model::GoShared<tidb_model::IndexInfo>> {
        // Go appends the session's `*model.IndexInfo` itself.
        let Some(hypo) = self.hypo_indexes.as_deref() else {
            return Vec::new();
        };
        // Go `getPossibleAccessPaths`: the indexes of
        // `GetHypoIndexTableInfo`, their parts pointing at the hidden
        // columns of the table EXPLAIN plans.
        let Some(info) = self.find_table(db_name, table_name).and_then(|table| table.table_info.clone()) else {
            return Vec::new();
        };
        let (_, indexes) = hypo.table_info_for(db_name, &info.read());
        indexes.into_iter().map(tidb_model::GoShared::new).collect()
    }

    fn hypo_source_table(
        &self,
        db_name: &str,
        table: &crate::table_source::SourceTable,
    ) -> Option<crate::table_source::SourceTable> {
        let hypo = self.hypo_indexes.as_deref()?;
        let info = table.table_info.as_ref()?;
        let (hypo_info, _) = hypo.table_info_for(db_name, &info.read());
        let common = tidb_table::table_from_meta::table_from_meta(
            &hypo_info?,
            &tidb_table::table_from_meta::AutoIdSource::Unavailable,
        )
        .ok()?;
        Some(kv_source_table(&std::sync::Arc::new(common), db_name, table.db_info.clone()?))
    }

    fn uses_hypo_tiflash_replicas(&self, db_name: &str, table_name: &str) -> bool {
        self.hypo_tiflash_replicas
            .as_deref()
            .is_some_and(|replicas| replicas.contains(db_name, table_name))
    }

    fn find_table_ignoring_local_temporary(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Option<&crate::table_source::SourceTable> {
        self.view
            .find_table(self.view.detached(), &CatalogTableKey::new(db_name, table_name))
    }

    fn try_find_view_ignoring_local_temporary(&self, db: &str, table: &str) -> Result<Option<&SourceView>, tidb_terror::MysqlError> {
        let key = CatalogTableKey::new(db, table);
        self.view.ensure_loaded(self.view.detached(), &key)?;
        Ok(self.view.find_view(self.view.detached(), &key))
    }

    fn find_view_ignoring_local_temporary(
        &self,
        db_name: &str,
        view_name: &str,
    ) -> Option<&SourceView> {
        self.view
            .find_view(self.view.detached(), &CatalogTableKey::new(db_name, view_name))
    }

    fn find_view(
        &self,
        db_name: &str,
        view_name: &str,
    ) -> Option<&SourceView> {
        self.view
            .find_view(&self.view.image, &CatalogTableKey::new(db_name, view_name))
    }

    fn privilege_verifier(
        &self,
    ) -> Option<&dyn crate::table_source::PrivilegeVerifier> {
        self.privilege_verifier
            .as_ref()
            .map(|verifier| verifier as &dyn crate::table_source::PrivilegeVerifier)
    }

    fn record_related_table_for_mdl(&self, table_id: i64) {
        if let Some(record) = &self.mdl_related_table {
            record(table_id);
        }
    }

    fn record_related_table(&self, table_id: i64) {
        if let Some(record) = &self.related_table_ids {
            record(table_id);
        }
    }

    fn find_sequence(&self, db_name: &str, table_name: &str) -> Option<&str> {
        self.view
            .find_sequence(&CatalogTableKey::new(db_name, table_name))
            .map(|(name, _)| name)
    }

    fn sequence_id(&self, db_name: &str, table_name: &str) -> Option<i64> {
        self.view.find_sequence(&CatalogTableKey::new(db_name, table_name)).map(|(_, id)| id)
    }
}

impl SessionExtendedInfoSchema {
    /// Materializes the narrow `infoschema` view consumed by the ported Go
    /// logical planner. Storage handles, rows, statistics and allocators stay
    /// in this catalog; only immutable schema metadata crosses the seam.
    pub fn planner_catalog(
        &self,
        current_database: &str,
        latest_index_schema: Option<Arc<crate::table_source::LatestIndexSchema>>,
    ) -> PlannerCatalog {
        PlannerCatalog {
            current_database: current_database.to_owned(),
            view: self.planner_schema_view(),
            latest_index_schema,
            schema_meta_version: self.metadata_version(),
            hypo_indexes: None,
            hypo_tiflash_replicas: None,
            hypo_index_hint_outside_explain: false,
            dirty_tables: tidb_kv::staged_writes::DirtyTableIds::new(),
            privilege_verifier: None,
            mdl_related_table: None,
            related_table_ids: None,
            masking_policies: Some(Arc::clone(&self.schema.masking_policies)),
            mdl_policy_schemas: self.mdl_policy_sources(),
        }
    }

    /// The planner's view of this catalog's schema, built on first use and
    /// shared by every statement that plans against the same catalog image
    /// (Go's immutable `InfoSchema` per schema version). Any mutation drops
    /// it, so a statement never plans against a schema that has moved.
    ///
    /// Under V2 the statements of this image share a lazy layer over it,
    /// which converts each stored table they plan against once (the image
    /// never changes, so neither do its conversions). The layer moves to a
    /// fresh one after `SHARED_LAZY_TABLES` conversions, so the tables it
    /// keeps alive past the V2 table cache stay bounded. (A layer per
    /// statement looked every table up twice in V2 and converted it again,
    /// a dozen allocations per statement.)
    pub fn planner_schema_view(&self) -> Arc<PlannerSchemaView> {
        let shared = self.planner_view.get_or_init(|| {
            let image = self.planner_image.get_or_init(|| Arc::new(self.build_planner_schema_view(true)));
            Arc::new(PlannerSchemaView {
                image: Arc::clone(image),
                lazy: None,
                shared_lazy: Default::default(),
            })
        });
        let Some(source) = self.v2() else {
            return Arc::clone(shared);
        };
        if let Some(view) = shared.shared_lazy.load_full() {
            let converted = view.lazy.as_ref().map_or(0, |lazy| lazy.converted.load(std::sync::atomic::Ordering::Relaxed));
            if converted < SHARED_LAZY_TABLES {
                return view;
            }
        }
        let view = Arc::new(PlannerSchemaView {
            image: Arc::clone(&shared.image),
            lazy: Some(LazyPlannerSchema::new(source.clone())),
            shared_lazy: Default::default(),
        });
        shared.shared_lazy.store(Some(Arc::clone(&view)));
        view
    }

    /// The memory schemas' tables, one set per set of memory databases: a
    /// schema version that shares them (every DDL leaves them alone) shares
    /// what earlier versions converted.
    fn memory_planner_tables(&self) -> Arc<MemoryPlannerTables> {
        let is_memory_database = |name: &str| {
            name.go_lower_eq(crate::infoschema_meta::INFORMATION_SCHEMA)
                || name.go_lower_eq(crate::metricsschema::METRICS_SCHEMA)
                || name.go_lower_eq("performance_schema")
        };
        let databases: Vec<(String, Arc<Database>)> = self
            .schema
            .databases
            .iter()
            .filter(|(_, database)| is_memory_database(&database.name()))
            .map(|(key, database)| (key.clone(), Arc::clone(database)))
            .collect();
        let mut cache = self
            .schema
            .memory_planner_tables
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let shared = cache.databases.len() == databases.len()
            && cache.databases.iter().zip(&databases).all(|((_, cached), (_, database))| Arc::ptr_eq(cached, database));
        if !shared {
            *cache = Arc::new(MemoryPlannerTables { databases, ..MemoryPlannerTables::default() });
        }
        Arc::clone(&cache)
    }

    /// Builds the view, with the session's LOCAL temporary tables resolving
    /// first when `with_local_temporary` (Go's `SessionExtendedInfoSchema`),
    /// or without them (its `DetachLocalTemporaryTableInfoSchema`).
    fn build_planner_schema_view(&self, with_local_temporary: bool) -> PlannerSchemaImage {
        let databases = self.schema.databases.keys().cloned().collect();
        let memory = self.memory_planner_tables();
        let mut tables = HashMap::default();
        let mut views = HashMap::default();
        let mut sequences = HashMap::default();
        for (database_key, database) in self.schema.databases.iter() {
            let resolve_db_info = database.info.clone();
            let db_name = database.name();
            for (entry_name, entry) in &database.tables {
                // The owning catalog already stores Go-folded keys. Preserve
                // those keys rather than folding original metadata again.
                let key = || CatalogTableKey {
                    database: database_key.clone(),
                    table: entry_name.clone(),
                };
                match &**entry {
                    // In `memory`.
                    TableEntry::Kv(_) if is_virtual_schema_table(&db_name, entry_name) => {}
                    TableEntry::Kv(table) => {
                        tables.insert(
                            key(),
                            kv_source_table(table, &db_name, resolve_db_info.clone()),
                        );
                    }
                    TableEntry::View(view) => {
                        views.insert(
                            key(),
                            source_view(resolve_db_info.clone(), view),
                        );
                    }
                    TableEntry::Sequence(sequence) => {
                        sequences.insert(key(), (sequence.name.clone(), sequence.id));
                    }
                }
            }
        }
        let with_local_temporary = with_local_temporary && !self.local_temporary.is_empty();
        if with_local_temporary {
            for (key, entry) in &self.local_temporary {
                let TableEntry::Kv(table) = &**entry else {
                    continue;
                };
                // Go's `SessionTables` keeps each table's `DBInfo`, so a
                // table outlives its dropped schema under that name.
                let db_info = self.schema.databases.get(&key.database).map_or_else(
                    || tidb_model::DBInfo {
                        id: table.read_meta().db_id,
                        name: tidb_ast::CiString::new(key.database.clone()),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::DBInfo::default()
                    },
                    |database| database_info(database),
                );
                let db_name = db_info.name.original().to_owned();
                // A view or sequence is a table of the same namespace.
                views.remove(key);
                sequences.remove(key);
                tables.insert(
                    key.clone(),
                    kv_source_table(table, &db_name, tidb_model::GoShared::new(db_info)),
                );
            }
        }
        // A view reads around the session's temporary tables (Go
        // `buildDataSource` under `buildingViewStack`); with none attached
        // the image is its own detached form (Go's
        // `DetachLocalTemporaryTableInfoSchema` returns it unchanged).
        let detached = (with_local_temporary && !self.local_temporary.is_empty())
            .then(|| Arc::new(self.build_planner_schema_view(false)));
        PlannerSchemaImage {
            databases,
            tables,
            memory,
            views,
            sequences,
            detached,
        }
    }

    /// Snapshots the latest-domain metadata read by Go
    /// `planner/util/domainmisc.GetLatestIndexInfo`.
    #[must_use]
    pub fn latest_index_schema(&self) -> &Arc<crate::table_source::LatestIndexSchema> {
        self.schema.latest_index_schema.get_or_init(|| {
            Arc::new(crate::table_source::LatestIndexSchema {
                schema_meta_version: self.schema.metadata_version,
                table_indexes: Default::default(),
                lazy: self.v2().cloned(),
                codec: Arc::new(self.tidb_decode_key_snapshot()),
                resource_group_burst_limits: self
                    .resource_groups()
                    .filter_map(|group| {
                        let settings = group.settings.as_ref()?;
                        Some((group.name.lowercase().to_owned(), settings.get_burst_limit_adjusted()))
                    })
                    .collect(),
            })
        })
    }
}

/// Go's memory-table `ColumnInfo` (`infoschema.buildColumnInfo`): a public
/// column at `offset` whose id is its position plus one (`c.ID = int64(i) + 1`
/// as `infoschema` installs the table).
fn memory_column(
    offset: usize,
    name: &str,
    field_type: &tidb_datatype::FieldType,
) -> crate::table_source::SourceColumn {
    crate::table_source::SourceColumn::new(tidb_model::GoShared::new(tidb_model::ColumnInfo {
        id: offset as i64 + 1,
        name: tidb_ast::CiString::new(name),
        offset: offset as i64,
        field_type: field_type.clone(),
        state: tidb_model::SchemaState::PUBLIC,
        ..tidb_model::ColumnInfo::default()
    }))
}

/// The planner's `SourceTable` for a stored table of the schema `db_name`
/// (Go's `TableInfo` as `buildDataSource` reads it).
fn kv_source_table(
    table: &std::sync::Arc<crate::TableCommon>,
    db_name: &str,
    resolve_db_info: tidb_model::GoShared<tidb_model::DBInfo>,
) -> crate::table_source::SourceTable {

    // Go `buildDataSource` reads `TableInfo.Columns` and `.Indices` as
    // `TableFromMeta` loaded them, in their stored order.
    let meta = table.meta();
    let info = meta.read();
    // Go `tbl.Cols()`: the table's own `table.Column`s.
    let columns = table.shared_columns();
    let mut source_table = crate::table_source::SourceTable {
        db_name: db_name.to_owned(),
        physical_table_id: table.table_id(),
        partition_expression_is_column: table.partition().is_some_and(
            |partition| {
                matches!(
                    partition.expr,
                    tidb_expr::expression::Expression::Column(_)
                )
            },
        ),
        columns,
        table: Some(std::sync::Arc::clone(table)),
        ..crate::table_source::SourceTable::default()
    };
    drop(info);
    source_table.attach_resolve_metadata(resolve_db_info, Some(meta));
    source_table
}

/// The `DBInfo` the planner resolves a schema's names with: the schema's own.
fn database_info(database: &Database) -> tidb_model::DBInfo {
    database.info.read().clone()
}
