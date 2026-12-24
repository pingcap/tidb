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
        session.prepared_statements.get("s").unwrap().table_names.with(version, <[(String, String)]>::to_vec)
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
        Some(&[("test".to_owned(), "kept_for_mdl".to_owned())][..])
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
