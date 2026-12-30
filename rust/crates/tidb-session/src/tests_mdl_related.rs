#![cfg(test)]

use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use crate::{MdlRelatedTableSink, Session};

#[derive(Default)]
struct RecordingMdlSink {
    tables: Mutex<Vec<(i64, i64)>>,
    unresolved: Mutex<usize>,
}

impl MdlRelatedTableSink for RecordingMdlSink {
    fn record_table(&self, table_id: i64, version: i64) {
        self.tables.lock().unwrap().push((table_id, version));
    }

    fn record_unresolved(&self) {
        *self.unresolved.lock().unwrap() += 1;
    }
}

#[test]
fn view_query_records_base_table_ids_for_mdl() {
    let sink = Arc::new(RecordingMdlSink::default());
    let mut session = Session::new();
    session.set_mdl_related_table_sink(sink.clone());
    session
        .run("CREATE TABLE base_for_mdl (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE VIEW view_for_mdl AS SELECT id FROM base_for_mdl")
        .unwrap();
    sink.tables.lock().unwrap().clear();
    *sink.unresolved.lock().unwrap() = 0;
    session.run("BEGIN").unwrap();
    session.run("SELECT * FROM view_for_mdl").unwrap();

    let tables = sink.tables.lock().unwrap();
    // Go's preprocessor locks the view's own id (`handleTableName` ->
    // `tryLockMDLAndUpdateSchemaIfNecessary`), then `buildDataSource` locks
    // the base table; the in-process tier records the base table alone.
    let expected = 2;
    assert_eq!(
        tables.len(),
        expected,
        "a view must pin its concrete base table"
    );
    assert!(tables.iter().all(|(id, _)| *id > 0));
    assert_eq!(*sink.unresolved.lock().unwrap(), 0);
}

#[test]
fn autocommit_locking_read_records_mdl_but_plain_read_does_not() {
    let sink = Arc::new(RecordingMdlSink::default());
    let mut session = Session::new();
    session.set_mdl_related_table_sink(sink.clone());
    session
        .run("CREATE TABLE locking_for_mdl (id INT PRIMARY KEY)")
        .unwrap();

    session.run("SELECT * FROM locking_for_mdl").unwrap();
    assert!(sink.tables.lock().unwrap().is_empty());

    session
        .run("SELECT * FROM locking_for_mdl FOR UPDATE")
        .unwrap();
    assert_eq!(sink.tables.lock().unwrap().len(), 1);
}

/// Go locks a view's tables as `buildDataSource` resolves them, so a name in
/// the body that is a CTE locks nothing -- not the stored table that happens
/// to share its name -- while the table the CTE reads is locked.
#[test]
fn view_body_tables_are_locked_as_the_planner_resolves_them() {
    let sink = Arc::new(RecordingMdlSink::default());
    let mut session = Session::new();
    session.set_mdl_related_table_sink(sink.clone());
    session.run("CREATE TABLE c (id INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE base_for_cte (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE VIEW cte_view AS WITH c AS (SELECT id FROM base_for_cte) SELECT * FROM c")
        .unwrap();
    let rows = crate::tests_support::row_text(session.run(
        "SELECT tidb_table_id FROM information_schema.tables \
         WHERE table_schema = 'test' AND table_name = 'base_for_cte'",
    ));
    let base: i64 = rows[0][0].parse().unwrap();
    sink.tables.lock().unwrap().clear();
    session.run("BEGIN").unwrap();
    session.run("SELECT * FROM cte_view").unwrap();
    let mut locked: Vec<i64> = sink.tables.lock().unwrap().iter().map(|(id, _)| *id).collect();
    locked.dedup();
    // The view itself first (preprocess), then what its body resolves.
    let rows = crate::tests_support::row_text(session.run(
        "SELECT tidb_table_id FROM information_schema.tables \
         WHERE table_schema = 'test' AND table_name = 'cte_view'",
    ));
    let view: i64 = rows[0][0].parse().unwrap();
    assert_eq!(locked, [view, base]);
    assert_eq!(*sink.unresolved.lock().unwrap(), 0);
}

/// Go `planCachePreprocess` step 3 locks the `PlanCacheStmt.dbName` /
/// `tblName` tables on every EXECUTE and preprocesses the statement again
/// only when the schema version moved (step 4). The kept names lock the
/// table on each EXECUTE inside a transaction, and a DDL refreshes them.
#[test]
fn an_execute_in_a_transaction_locks_the_tables_prepare_named() {
    let sink = Arc::new(RecordingMdlSink::default());
    let mut session = Session::new();
    session.set_mdl_related_table_sink(sink.clone());
    session.run("CREATE TABLE kept_for_mdl (id INT PRIMARY KEY, v INT)").unwrap();
    session.run("PREPARE s FROM 'SELECT v FROM kept_for_mdl WHERE id = ?'").unwrap();
    session.run("SET @id = 1").unwrap();
    let schema_version = |session: &Session| session.lock_catalog().unwrap().schema_version();
    let kept = |session: &Session, version: u64| {
        session.prepared_statements.get("s").unwrap().ast.table_names().with(version, <[(tidb_ast::Name, tidb_ast::Name)]>::to_vec)
    };

    let locked = |session: &mut Session| {
        sink.tables.lock().unwrap().clear();
        session.run("EXECUTE s USING @id").unwrap();
        sink.tables.lock().unwrap().clone()
    };
    session.run("BEGIN").unwrap();
    let first = locked(&mut session);
    assert!(!first.is_empty());
    assert_eq!(locked(&mut session), first, "each EXECUTE locks the same tables");
    let before = schema_version(&session);
    assert_eq!(
        kept(&session, before).as_deref(),
        Some(&[("test".into(), "kept_for_mdl".into())][..])
    );
    session.run("COMMIT").unwrap();

    session.run("ALTER TABLE kept_for_mdl ADD COLUMN w INT").unwrap();
    let after = schema_version(&session);
    assert_ne!(before, after);
    session.run("BEGIN").unwrap();
    let refreshed = locked(&mut session);
    assert_eq!(refreshed.len(), first.len());
    assert!(
        refreshed.iter().zip(&first).all(|(now, then)| now.0 == then.0 && now.1 > then.1),
        "the altered table is locked at its new version: {refreshed:?} after {first:?}"
    );
    assert!(kept(&session, after).is_some(), "the new schema version preprocesses again");
    session.run("COMMIT").unwrap();
}

/// Go `tryLockMDLAndUpdateSchemaIfNecessary`: "We need to write 0 to the map
/// to block the txn", before the latest schema is read: a DDL whose version
/// this node acknowledges meanwhile must see the table in use.
#[test]
fn a_table_blocks_ddl_before_its_latest_definition_is_read() {
    struct Latest {
        schema: Arc<tidb_infoschema::SessionExtendedInfoSchema>,
        registry: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
        table_id: i64,
        blocked: Mutex<Vec<bool>>,
    }
    impl Latest {
        fn note(&self) {
            self.blocked.lock().unwrap().push(self.registry.blocker(1, &[self.table_id]).is_some());
        }
    }
    impl crate::LatestInfoSchema for Latest {
        fn latest(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
            self.note();
            Arc::clone(&self.schema)
        }
        fn schema_meta_version(&self) -> i64 {
            self.latest().schema_meta_version()
        }
        fn read_latest_index_schema(
            &self,
            read: &mut dyn FnMut(&Arc<tidb_infoschema::table_source::LatestIndexSchema>),
        ) {
            read(self.latest().latest_index_schema());
        }
        fn version_of_image(&self, image: &tidb_infoschema::CatalogImage) -> Option<i64> {
            self.note();
            self.schema.version_of_image(image)
        }
        fn table_from_meta(&self, _: &tidb_model::TableInfo, _: i64) -> Result<tidb_table::tables::TableCommon, String> {
            unreachable!("no index changed")
        }
    }
    let registry = Arc::new(tidb_ddl::schema_sync::SchemaPinRegistry::default());
    let _pin = tidb_ddl::schema_sync::SchemaPinGuard::hold(&registry.connection(7), 1);
    let mut session = Session::new();
    session.set_mdl_related_table_sink(Arc::new(tidb_domain_core::schema_sync::ConnectionMdlSink::new(Arc::clone(&registry), 7)));
    session.run("create table t_reserved (a int primary key)").unwrap();
    let schema = Arc::new(session.lock_catalog().unwrap().clone());
    let table_id = schema.related_table_id_for_mdl("test", "t_reserved").unwrap().unwrap();
    let latest = Arc::new(Latest { schema, registry: Arc::clone(&registry), table_id, blocked: Mutex::default() });
    session.set_latest_info_schema(latest.clone());
    session.run("begin").unwrap();
    latest.blocked.lock().unwrap().clear();
    session.run("select * from t_reserved").unwrap();
    let blocked = latest.blocked.lock().unwrap().clone();
    // The planner reads the latest schema again once the table is bound.
    assert_eq!(blocked.first(), Some(&true), "{blocked:?}");
}
