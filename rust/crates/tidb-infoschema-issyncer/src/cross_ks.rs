// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `NewLoaderForCrossKS` and `NewCrossKSSyncer` isolation rules.
use tidb_infoschema::cluster_catalog::{
    list_tables, with_meta_reader, ClusterCatalogError, MetaSnapshot,
};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::{GoShared, GoSharedPointerSlice, SchemaDiff};

/// Go `Loader.fetchAllSchemasWithTables`, `LoadWithTS` and `Builder.WithCrossKS`.
pub fn load_info_schema<S: MetaSnapshot>(
    snapshot: &mut S,
) -> Result<SessionExtendedInfoSchema, ClusterCatalogError> {
    let version = with_meta_reader(snapshot, |meta| {
        meta.get_schema_version_with_non_empty_diff()
    })?;
    let not_found = || {
        ClusterCatalogError::Sql(tidb_terror::MysqlError::unknown(
            "system database not found",
        ))
    };
    // Go `fetchAllSchemasWithTables`: a legacy NextGen keyspace keeps the
    // Classic `mysql` id.
    let id = with_meta_reader(snapshot, |meta| meta.system_database_id())?;
    if id == 0 {
        return Err(not_found());
    }
    let database = with_meta_reader(snapshot, |meta| meta.database(id))?;
    let mut database = database.ok_or_else(not_found)?;
    database.deprecated_tables = GoSharedPointerSlice::from_handles(
        list_tables(snapshot, id)?
            .into_iter()
            .map(|table| Some(GoShared::new(table)))
            .collect(),
    );
    let (policies, groups) = with_meta_reader(snapshot, |meta| {
        Ok((meta.policies()?, meta.resource_groups()?))
    })?;
    Ok(SessionExtendedInfoSchema::init_with_db_infos_for_cross_ks(
        vec![GoShared::new(database)],
        policies,
        groups.iter().map(|group| (**group).clone()).collect(),
        version,
    ))
}

/// Go `Loader.LoadWithTS`'s `legacyNextGen` initialization: whether the
/// target is a NextGen keyspace retaining Classic system-table IDs, read once
/// per loader from the first loaded snapshot.
pub fn init_legacy_next_gen<S: MetaSnapshot>(
    snapshot: &mut S,
    legacy_next_gen: &std::sync::OnceLock<bool>,
) -> Result<bool, ClusterCatalogError> {
    if let Some(legacy) = legacy_next_gen.get() {
        return Ok(*legacy);
    }
    let legacy = with_meta_reader(snapshot, |meta| meta.is_legacy_next_gen())?;
    Ok(*legacy_next_gen.get_or_init(|| legacy))
}

/// Go `Loader.skipLoadingDiff`: a cross-KS loader loads only the diffs of
/// system tables (`latest` is Go's `infoCache.GetLatest()`).
pub fn skip_loading_diff<S: MetaSnapshot>(
    snapshot: &mut S,
    latest: &tidb_infoschema::SessionExtendedInfoSchema,
    cross_ks: bool,
    is_legacy_next_gen: bool,
    diff: &SchemaDiff,
) -> Result<bool, ClusterCatalogError> {
    if !cross_ks {
        return Ok(false);
    }
    // Go: "we don't check AffectedOpts, as we forbid doing DDL which involve
    // multiple table IDs on system tables in nextgen, such as RenameTables,
    // TruncateTable, ExchangePartition, etc."
    let is_related_to_system_tables =
        tidb_infoschema::is_system_table_in_next_gen(latest, is_legacy_next_gen, diff.table_id)
            || tidb_infoschema::is_system_table_in_next_gen(
                latest,
                is_legacy_next_gen,
                diff.old_table_id,
            );
    if is_related_to_system_tables || !is_legacy_next_gen {
        return Ok(!is_related_to_system_tables);
    }
    // Go: "A newly created legacy built-in is absent from the cached schema.
    // Resolve unknown IDs from the same snapshot used to apply the diffs,
    // including later changes in this batch, so assumed servers can
    // acknowledge the table's MDL."
    let old_schema_id = if diff.old_schema_id == 0 {
        diff.schema_id
    } else {
        diff.old_schema_id
    };
    for (schema_id, table_id) in [
        (diff.schema_id, diff.table_id),
        (old_schema_id, diff.old_table_id),
    ] {
        if table_id == 0 || latest.table_item_by_id(table_id).is_some() {
            continue;
        }
        let Some(database) = latest.schema_by_id(schema_id) else {
            continue;
        };
        let database_name = database.read().name.lowercase().to_owned();
        if !tidb_metadef::is_system_db(&database_name) {
            continue;
        }
        let table = with_meta_reader(snapshot, |meta| meta.table(schema_id, table_id))?;
        if table.is_some_and(|table| {
            tidb_metadef::is_builtin_system_table(&database_name, table.name.lowercase())
        }) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Go `Syncer.skipMDLCheck`: the cross-KS session cannot hold user-table MDL.
pub fn skip_mdl_check(
    cross_ks: bool,
    table_ids: &[i64],
    is: &tidb_infoschema::SessionExtendedInfoSchema,
    is_legacy_next_gen: bool,
) -> bool {
    // Go: "for cross keyspace syncer, we only care about the system tables,
    // so we can skip the MDL check for user tables."
    cross_ks
        && !table_ids
            .iter()
            .any(|id| tidb_infoschema::is_system_table_in_next_gen(is, is_legacy_next_gen, *id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_ast::CiString;
    use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaPairs};
    use tidb_infoschema::SessionExtendedInfoSchema;
    use tidb_meta::transaction::{MemoryTransaction, Mutator};
    use tidb_metadef::system::GLOBAL_PRIV_TABLE_ID;
    use tidb_metadef::RESERVED_GLOBAL_ID_UPPER_BOUND as RESERVED;
    use tidb_model::{db::DBInfo, table_info::TableInfo, SchemaState};
    use tidb_structure::transaction::RawTransaction;

    fn table(id: i64, db_id: i64, name: &str) -> TableInfo {
        TableInfo {
            id,
            db_id,
            name: CiString::new(name.to_owned()),
            state: SchemaState::PUBLIC,
            ..TableInfo::default()
        }
    }

    fn database(id: i64, name: &str, tables: Vec<TableInfo>) -> GoShared<DBInfo> {
        GoShared::new(DBInfo {
            id,
            name: CiString::new(name.to_owned()),
            state: SchemaState::PUBLIC,
            deprecated_tables: GoSharedPointerSlice::from_handles(
                tables.into_iter().map(|t| Some(GoShared::new(t))).collect(),
            ),
            ..DBInfo::default()
        })
    }

    /// Go's cached schema: `mysql` (id 2) with the built-in `stats_meta`
    /// (9999) and `custom_table` (10000), plus `test` (id 1).
    fn cached_schema(with_test: bool) -> SessionExtendedInfoSchema {
        let mut databases = vec![database(
            2,
            "mysql",
            vec![
                table(9999, 2, "stats_meta"),
                table(10000, 2, "custom_table"),
            ],
        )];
        if with_test {
            databases.push(database(1, "test", vec![]));
        }
        SessionExtendedInfoSchema::init_with_db_infos_for_cross_ks(databases, vec![], vec![], 1)
    }

    fn diff(table_id: i64, old_table_id: i64) -> SchemaDiff {
        SchemaDiff {
            table_id,
            old_table_id,
            ..Default::default()
        }
    }

    /// A meta snapshot over a source transaction.
    struct Snapshot(MemoryTransaction);

    impl MetaSnapshot for Snapshot {
        fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
            self.0
                .get(key)
                .map_err(|error| ClusterCatalogError::Snapshot(error.to_string()))
        }
        fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
            Ok(self
                .0
                .entries()
                .range(prefix.to_vec()..)
                .take_while(|(key, _)| key.starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect())
        }
    }

    /// A snapshot that fails its first read: the cases that must not read.
    fn unread() -> Snapshot {
        Snapshot(MemoryTransaction::default().with_get_error(0, "unexpected read"))
    }

    /// An empty schema image.
    fn empty() -> SessionExtendedInfoSchema {
        SessionExtendedInfoSchema::init_with_db_infos_for_cross_ks(vec![], vec![], vec![], 0)
    }

    /// Go `TestLoaderSkipLoadingDiff`.
    #[test]
    fn test_loader_skip_loading_diff() {
        let empty = empty();
        for (table, old) in [
            (0, 0),
            (100, 0),
            (0, 100),
            (100, 100),
            (RESERVED, 0),
            (0, RESERVED),
            (RESERVED, RESERVED),
        ] {
            assert!(
                !skip_loading_diff(&mut unread(), &empty, false, false, &diff(table, old)).unwrap()
            );
        }
        let latest = cached_schema(false);
        for legacy in [false, true] {
            for (id, skip_native, skip_legacy) in [
                (0, true, true),
                (123, true, true),
                (9999, true, false),
                (10000, true, true),
                (GLOBAL_PRIV_TABLE_ID, false, true),
            ] {
                let want = tidb_config_kerneltype::is_classic()
                    || if legacy { skip_legacy } else { skip_native };
                for diff in [diff(id, 0), diff(0, id), diff(id, id)] {
                    // The cached mysql schema has no unknown built-in to
                    // resolve, so none of these reads the snapshot.
                    assert_eq!(
                        skip_loading_diff(&mut unread(), &latest, true, legacy, &diff).unwrap(),
                        want,
                        "legacy={legacy} id={id}"
                    );
                }
            }
            // "AffectedOpts alone must not make a diff relevant to system tables."
            for affected in [
                tidb_model::AffectedOption {
                    schema_id: 2,
                    table_id: 9999,
                    ..Default::default()
                },
                tidb_model::AffectedOption {
                    old_schema_id: 2,
                    old_table_id: GLOBAL_PRIV_TABLE_ID,
                    ..Default::default()
                },
            ] {
                let mut diff = diff(100, 100);
                diff.affected_options =
                    GoSharedPointerSlice::from_handles(vec![Some(GoShared::new(affected))]);
                assert!(skip_loading_diff(&mut unread(), &latest, true, legacy, &diff).unwrap());
            }
        }
    }

    /// Go `TestLoaderSkipLoadingDiffMetadata`.
    #[test]
    fn test_loader_skip_loading_diff_metadata() {
        if tidb_config_kerneltype::is_classic() {
            // Go: "snapshot classification of legacy system tables requires NextGen".
            return;
        }
        let latest = cached_schema(true);
        let snapshot_with = |table_name: Option<&str>| {
            let mut txn = MemoryTransaction::default();
            let meta = Mutator::new(&mut txn);
            meta.create_database(&DBInfo {
                id: 2,
                name: CiString::new("mysql".to_owned()),
                ..DBInfo::default()
            })
            .unwrap();
            if let Some(name) = table_name {
                meta.create_table_or_view(2, &table(101, 2, name)).unwrap();
            }
            drop(meta);
            Snapshot(txn)
        };
        let schema_diff =
            |schema_id: i64, old_schema_id: i64, table_id: i64, old_table_id: i64| SchemaDiff {
                schema_id,
                old_schema_id,
                table_id,
                old_table_id,
                ..Default::default()
            };
        // (name, diff, the stored table's name, native, skip, reads)
        for (name, diff, table_name, native, skip, reads) in [
            (
                "new built-in",
                schema_diff(2, 0, 101, 0),
                Some("global_priv"),
                false,
                false,
                true,
            ),
            (
                "custom mysql table",
                schema_diff(2, 0, 101, 0),
                Some("custom_new"),
                false,
                true,
                true,
            ),
            (
                "missing table",
                schema_diff(2, 0, 101, 0),
                None,
                false,
                true,
                true,
            ),
            (
                "cached built-in",
                schema_diff(2, 0, 9999, 0),
                None,
                false,
                false,
                false,
            ),
            (
                "cached custom table",
                schema_diff(2, 0, 10000, 0),
                None,
                false,
                true,
                false,
            ),
            (
                "user database",
                schema_diff(1, 0, 101, 0),
                None,
                false,
                true,
                false,
            ),
            (
                "unknown database",
                schema_diff(3, 0, 101, 0),
                None,
                false,
                true,
                false,
            ),
            (
                "zero table ID",
                schema_diff(2, 0, 0, 0),
                None,
                false,
                true,
                false,
            ),
            (
                "old ID in same database",
                schema_diff(2, 0, 0, 101),
                Some("global_priv"),
                false,
                false,
                true,
            ),
            (
                "old database ID",
                schema_diff(1, 2, 0, 101),
                Some("global_priv"),
                false,
                false,
                true,
            ),
            (
                "old user database",
                schema_diff(2, 1, 0, 101),
                None,
                false,
                true,
                false,
            ),
            (
                "native NextGen",
                schema_diff(2, 0, 101, 0),
                None,
                true,
                true,
                false,
            ),
        ] {
            let mut snapshot = if reads {
                snapshot_with(table_name)
            } else {
                unread()
            };
            assert_eq!(
                skip_loading_diff(&mut snapshot, &latest, true, !native, &diff).unwrap(),
                skip,
                "{name}"
            );
        }
        // "lookup error": the snapshot's failure is the loader's.
        let error = skip_loading_diff(
            &mut unread(),
            &latest,
            true,
            true,
            &schema_diff(2, 0, 101, 0),
        )
        .unwrap_err();
        assert!(error.to_string().contains("unexpected read"), "{error}");
    }

    /// Go `TestSyncerSkipMDLCheck`.
    #[test]
    fn test_syncer_skip_mdl_check() {
        let empty = empty();
        for tables in [
            vec![],
            vec![123],
            vec![123, 456],
            vec![RESERVED],
            vec![123, RESERVED],
        ] {
            assert!(!skip_mdl_check(false, &tables, &empty, false));
        }
        let latest = cached_schema(false);
        for legacy in [false, true] {
            assert!(skip_mdl_check(true, &[], &latest, legacy));
            for (id, skip_native, skip_legacy) in [
                (0, true, true),
                (123, true, true),
                (9999, true, false),
                (10000, true, true),
                (GLOBAL_PRIV_TABLE_ID, false, true),
            ] {
                let want = tidb_config_kerneltype::is_classic()
                    || if legacy { skip_legacy } else { skip_native };
                assert_eq!(
                    skip_mdl_check(true, &[id], &latest, legacy),
                    want,
                    "legacy={legacy} id={id}"
                );
                assert_eq!(skip_mdl_check(true, &[123, id], &latest, legacy), want);
            }
        }
    }
}
