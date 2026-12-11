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

//! Go `br/pkg/registry/registration_test.go`, and the registration
//! transaction over a scripted session.

use std::collections::VecDeque;
use std::sync::Arc;

use tidb_ast::CiString;
use tidb_model::{ColumnInfo, IndexColumn, IndexInfo, SchemaState, TableInfo};

use super::*;

/// A session answering each statement with the next scripted rows and
/// recording the statements.
#[derive(Clone, Default)]
struct ScriptSession {
    log: Arc<Mutex<Vec<String>>>,
    rows: Arc<Mutex<VecDeque<Vec<Vec<Datum>>>>>,
}

impl ScriptSession {
    fn answer(&self, sql: &str) -> Vec<Vec<Datum>> {
        self.log
            .lock()
            .unwrap()
            .push(sql.split_whitespace().collect::<Vec<_>>().join(" "));
        self.rows.lock().unwrap().pop_front().unwrap_or_default()
    }

    fn script(&self, rows: Vec<Vec<Vec<Datum>>>) {
        *self.rows.lock().unwrap() = rows.into();
    }

    /// The first two words of each statement.
    fn statements(&self) -> Vec<String> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.split(' ').take(2).collect::<Vec<_>>().join(" "))
            .collect()
    }
}

impl Session for ScriptSession {
    fn execute(&self, _: &Context, sql: &str) -> Result<()> {
        self.answer(sql);
        Ok(())
    }
    fn execute_internal(&self, _: &Context, sql: &str, _: &[SqlArg<'_>]) -> Result<()> {
        self.answer(sql);
        Ok(())
    }
    fn create_database_on_exist_error(&self, _: &Context, _: &tidb_model::DBInfo) -> Result<()> {
        unimplemented!()
    }
    fn create_table(
        &self,
        _: &Context,
        _: &str,
        _: &TableInfo,
        _: crate::glue::CreateTableConfig,
    ) -> Result<()> {
        unimplemented!()
    }
    fn create_tables(
        &self,
        _: &Context,
        _: &[(String, Vec<TableInfo>)],
        _: crate::glue::CreateTableConfig,
    ) -> Option<Result<()>> {
        None
    }
    fn create_placement_policy(&self, _: &Context, _: &tidb_model::PolicyInfo) -> Result<()> {
        unimplemented!()
    }
    fn get_global_variable(&self, _: &str) -> Result<String> {
        unimplemented!()
    }
    fn get_global_sys_var(&self, _: &str) -> Result<String> {
        unimplemented!()
    }
    fn get_all_ddl_jobs(&self, _: &Context) -> Result<Vec<tidb_model::Job>> {
        unimplemented!()
    }
    fn alter_table_mode(
        &self,
        _: &Context,
        _: i64,
        _: i64,
        _: tidb_model::TableMode,
    ) -> Result<()> {
        unimplemented!()
    }
    fn exec_restricted_sql(
        &self,
        _: &Context,
        sql: &str,
        _: &[SqlArg<'_>],
    ) -> Result<Vec<Vec<Datum>>> {
        Ok(self.answer(sql))
    }
}

fn registry(se: &ScriptSession) -> Registry {
    Registry {
        se: Mutex::new(Box::new(se.clone())),
        heartbeat_session: Arc::new(Mutex::new(Box::new(ScriptSession::default()))),
        heartbeat_manager: Mutex::new(None),
        wait_ids: Mutex::new(Vec::new()),
        table_exists: true,
        route_schema_ready: false,
        stale_check_tick: Duration::from_secs(60),
    }
}

fn info() -> RegistrationInfo {
    RegistrationInfo {
        filter_strings: vec!["*.*".into()],
        restored_ts: 0,
        upstream_cluster_id: 42,
        with_sys_table: true,
        cmd: "Restore".into(),
        ..Default::default()
    }
}

/// A new registration: looked up and inserted in one pessimistic
/// transaction, its ID from `LAST_INSERT_ID()`.
#[test]
fn creates_a_new_registration() {
    let se = ScriptSession::default();
    // The conflict lookup, BEGIN, the lookup, the insert, then the ID.
    se.script(vec![
        vec![],
        vec![],
        vec![],
        vec![],
        vec![vec![Datum::UInt(7)]],
    ]);
    let r = registry(&se);
    let (id, ts) = r
        .resume_or_create_registration(&Context::background(), info(), false)
        .unwrap();
    assert_eq!((id, ts), (7, 0));
    assert_eq!(
        se.statements(),
        [
            "SELECT id,",
            "BEGIN PESSIMISTIC",
            "SELECT id,",
            "INSERT INTO",
            "SELECT LAST_INSERT_ID()",
            "COMMIT",
            "SELECT id"
        ]
    );
}

/// A paused registration with the same parameters is resumed.
#[test]
fn resumes_a_paused_registration() {
    let se = ScriptSession::default();
    se.script(vec![
        vec![],
        vec![],
        vec![vec![Datum::UInt(3), Datum::new_string_datum("paused")]],
    ]);
    let r = registry(&se);
    let (id, _) = r
        .resume_or_create_registration(&Context::background(), info(), false)
        .unwrap();
    assert_eq!(id, 3);
    assert_eq!(
        se.statements(),
        [
            "SELECT id,",
            "BEGIN PESSIMISTIC",
            "SELECT id,",
            "UPDATE mysql.tidb_restore_registry",
            "COMMIT",
            "SELECT id"
        ]
    );
}

/// A running registration fails the restore and rolls back.
#[test]
fn refuses_a_running_registration() {
    let se = ScriptSession::default();
    se.script(vec![
        vec![],
        vec![],
        vec![vec![Datum::UInt(3), Datum::new_string_datum("running")]],
    ]);
    let r = registry(&se);
    let err = r
        .resume_or_create_registration(&Context::background(), info(), false)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("task with ID 3 already exists and is running"),
        "{err}"
    );
    assert_eq!(se.statements().last().unwrap(), "ROLLBACK");
}

/// Routes are refused, as `--rename` has no SQL form.
/// Go `checkRouteColumnCompatibility`: routes need the route schema.
#[test]
fn routes_need_the_route_schema() {
    let se = ScriptSession::default();
    let r = registry(&se);
    let mut i = info();
    i.route_strings = vec!["a:b".into()];
    let err = r
        .resume_or_create_registration(&Context::background(), i, false)
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("restore rename requires a target TiDB whose mysql.tidb_restore_registry route schema is ready"),
        "{err}"
    );
    assert!(se.statements().is_empty());
}

/// Go's routed templates: `SHA2` filter hash, `route_hash`, and the
/// wildcard filter a legacy BR reads.
#[test]
fn creates_a_routed_registration() {
    let se = ScriptSession::default();
    let mut r = registry(&se);
    r.route_schema_ready = true;
    // The conflict lookup, BEGIN, the lookup, the insert, then the ID.
    se.script(vec![
        vec![],
        vec![],
        vec![],
        vec![],
        vec![vec![Datum::UInt(9)]],
    ]);
    let mut i = info();
    i.route_strings = vec!["b.t:z.t".into(), "a:b".into()];
    let (id, _) = r
        .resume_or_create_registration(&Context::background(), i, false)
        .unwrap();
    assert_eq!(id, 9);
    let log = se.log.lock().unwrap().clone();
    assert!(
        log.iter().any(|s| s.starts_with(
            "SELECT id, restored_ts, status, CAST(UNIX_TIMESTAMP(last_heartbeat_time) AS UNSIGNED INTEGER) FROM mysql.tidb_restore_registry WHERE filter_hash = SHA2(%?, 256) AND route_hash = %?"
        )),
        "{log:?}"
    );
    assert!(
        log.iter().any(|s| s.starts_with(
            "SELECT id, status FROM mysql.tidb_restore_registry WHERE filter_hash = SHA2(%?, 256) AND route_hash = %?"
        )),
        "{log:?}"
    );
    assert!(
        log.iter().any(|s| s.starts_with(
            "INSERT INTO mysql.tidb_restore_registry (filter_strings, filter_hash, source_filter_strings, route_strings, route_hash,"
        )),
        "{log:?}"
    );
}

/// Go `TestNormalizeRegistrationRoutes`.
#[test]
fn normalize_registration_routes_is_order_independent() {
    let mut first = RegistrationInfo {
        route_strings: vec!["b.t:z.t".into(), "a:b".into()],
        ..Default::default()
    };
    let mut second = RegistrationInfo {
        route_strings: vec!["a:b".into(), "b.t:z.t".into()],
        ..Default::default()
    };
    normalize_registration_routes(&mut first).unwrap();
    normalize_registration_routes(&mut second).unwrap();
    assert_eq!(first.route_strings, second.route_strings);
    assert_eq!(first.route_hash, second.route_hash);
    assert_eq!(first.route_hash.len(), 64);

    let mut invalid = RegistrationInfo {
        route_hash: "unexpected".into(),
        ..Default::default()
    };
    normalize_registration_routes(&mut invalid).unwrap_err();
    let mut mismatched = RegistrationInfo {
        route_strings: vec!["a:b".into()],
        route_hash: "unexpected".into(),
        ..Default::default()
    };
    let err = normalize_registration_routes(&mut mismatched).unwrap_err();
    assert!(
        err.to_string()
            .contains("restore route hash \"unexpected\" does not match route rules"),
        "{err}"
    );

    let mut large = RegistrationInfo {
        route_strings: (0..2500)
            .map(|i| format!("source.t{i:04}:target.t{i:04}"))
            .collect(),
        ..Default::default()
    };
    normalize_registration_routes(&mut large).unwrap();
    assert!(marshal_route_strings(&large.route_strings).len() > 64 * 1024);
    assert_eq!(
        unmarshal_route_strings(&marshal_route_strings(&large.route_strings)).unwrap(),
        large.route_strings
    );
    // Go's `json.Marshal` escapes HTML characters.
    assert_eq!(
        marshal_route_strings(&["`a<`:`b&`".to_owned()]),
        "[\"`a\\u003c`:`b\\u0026`\"]"
    );
}

/// Go `TestRegistrationClaimsRoutedTarget`.
#[test]
fn registration_claims_routed_target() {
    let cases: &[(&str, &[&str], &[&str], &str, &str, bool)] = &[
        ("identity route", &["target.t"], &[], "target", "t", true),
        (
            "different source exact routes collide",
            &["source.t"],
            &["source.t:target.t"],
            "target",
            "t",
            true,
        ),
        (
            "schema route claims corresponding table",
            &["source.*"],
            &["source:target"],
            "target",
            "t",
            true,
        ),
        (
            "schema route does not expand one selected table to entire target schema",
            &["source.t1"],
            &["source:target"],
            "target",
            "t2",
            false,
        ),
        (
            "exact table override wins over schema route",
            &["source.t1"],
            &["source:target", "source.t1:other.copy"],
            "target",
            "t1",
            false,
        ),
        (
            "exact table override claims its own target",
            &["source.t1"],
            &["source:target", "source.t1:other.copy"],
            "other",
            "copy",
            true,
        ),
        (
            "exact table route claims its target schema",
            &["source.t1"],
            &["source.t1:target.copy"],
            "target",
            "",
            true,
        ),
        (
            "exact table route does not claim another table of its target schema",
            &["source.t1"],
            &["source.t1:target.copy"],
            "target",
            "other",
            false,
        ),
        (
            "source routed away no longer claims original name",
            &["source.t"],
            &["source.t:other.t"],
            "source",
            "t",
            false,
        ),
        (
            "unselected route source does not claim target",
            &["unrelated.t"],
            &["source.t:target.t"],
            "target",
            "t",
            false,
        ),
    ];
    for (name, filters, routes, target_db, target_table, claimed) in cases {
        let f = tidb_table_filter::case_insensitive(tidb_table_filter::parse(filters).unwrap());
        let mut router_info = RegistrationInfo {
            route_strings: routes.iter().map(|r| (*r).to_owned()).collect(),
            ..Default::default()
        };
        normalize_registration_routes(&mut router_info).unwrap();
        let router = nameroute::parse(&router_info.route_strings).unwrap();
        assert_eq!(
            registration_claims_target(&router, f.as_ref(), target_db, target_table, false),
            *claimed,
            "{name}"
        );
    }
}

/// Go `TestPiTRRegistrationsConflictAtRoutedTargetSchema`'s snapshot case
/// (the PiTR tracker cases have no Rust log restore): a schema rule owns
/// its target independently of its tables.
#[test]
fn snapshot_schema_target_is_independent_of_its_tables() {
    let db = tidb_model::DBInfo {
        name: CiString::new("b"),
        ..Default::default()
    };
    let dbs = [metautil::Database {
        info: db.clone(),
        tables: Vec::new(),
    }];
    let tables = [metautil::Table::with_schema(
        db,
        TableInfo {
            name: CiString::new("t"),
            ..Default::default()
        },
    )];
    let registration = RegistrationInfoWithID {
        info: RegistrationInfo {
            cmd: "Full Restore".into(),
            ..Default::default()
        },
        restore_id: 1,
    };
    let owner_filter =
        tidb_table_filter::case_insensitive(tidb_table_filter::parse(&["q.u"]).unwrap());
    let owner_router = nameroute::parse(&["q.u:x.u"]).unwrap();
    let other_owner_router = nameroute::parse(&["q.u:z.u"]).unwrap();
    let router = nameroute::parse(&["b:x", "b.t:y.copy"]).unwrap();
    let err = check_for_table_conflicts(
        &dbs,
        &tables,
        &registration,
        owner_filter.as_ref(),
        &router,
        &owner_router,
        2,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("database x cannot be restored concurrently"),
        "{err}"
    );
    check_for_table_conflicts(
        &dbs,
        &tables,
        &registration,
        owner_filter.as_ref(),
        &router,
        &other_owner_router,
        2,
    )
    .unwrap();
    let table_only_router = nameroute::parse(&["b.t:y.copy"]).unwrap();
    check_for_table_conflicts(
        &dbs,
        &tables,
        &registration,
        owner_filter.as_ref(),
        &table_only_router,
        &owner_router,
        2,
    )
    .unwrap();
}

/// The current restore's table route decides the target a registered task
/// is checked against.
#[test]
fn current_table_route_is_checked_at_its_target() {
    let db = tidb_model::DBInfo {
        name: CiString::new("b"),
        ..Default::default()
    };
    let tables = [metautil::Table::with_schema(
        db,
        TableInfo {
            name: CiString::new("t"),
            ..Default::default()
        },
    )];
    let registration = RegistrationInfoWithID {
        info: RegistrationInfo {
            cmd: "Full Restore".into(),
            ..Default::default()
        },
        restore_id: 1,
    };
    let owner_filter =
        tidb_table_filter::case_insensitive(tidb_table_filter::parse(&["q.u"]).unwrap());
    let owner_router = nameroute::parse(&["q.u:y.copy"]).unwrap();
    let current = nameroute::parse(&["b.t:y.copy"]).unwrap();
    let err = check_for_table_conflicts(
        &[],
        &tables,
        &registration,
        owner_filter.as_ref(),
        &current,
        &owner_router,
        2,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("table y.copy cannot be restored by current task with ID 2"),
        "{err}"
    );
    let identity = nameroute::parse(&[] as &[&str]).unwrap();
    check_for_table_conflicts(
        &[],
        &tables,
        &registration,
        owner_filter.as_ref(),
        &identity,
        &owner_router,
        2,
    )
    .unwrap();
}

/// A routed registration `br` wrote: SQL `RESTORE` checks its routed
/// targets instead of refusing.
#[test]
fn checks_tables_against_a_routed_registration() {
    let se = ScriptSession::default();
    let mut r = registry(&se);
    r.route_schema_ready = true;
    let routes = vec!["`source`.`t`:`test`.`t`".to_owned()];
    let route_hash = {
        let mut i = RegistrationInfo {
            route_strings: routes.clone(),
            ..Default::default()
        };
        normalize_registration_routes(&mut i).unwrap();
        i.route_hash
    };
    let row = |filter: &str| {
        vec![
            Datum::UInt(5),
            Datum::new_string_datum(LEGACY_ROUTED_FILTER_STRINGS),
            Datum::new_string_datum(filter),
            Datum::new_string_datum(marshal_route_strings(&routes)),
            Datum::new_string_datum(route_hash.clone()),
            Datum::UInt(1),
            Datum::UInt(2),
            Datum::UInt(42),
            Datum::Int(0),
            Datum::new_string_datum("running"),
            Datum::new_string_datum("Full Restore"),
            Datum::new_string_datum(""),
        ]
    };
    let db = tidb_model::DBInfo {
        id: 1,
        name: CiString::new("test"),
        ..Default::default()
    };
    let t = metautil::Table::with_schema(
        db,
        TableInfo {
            id: 2,
            name: CiString::new("t"),
            ..Default::default()
        },
    );
    se.script(vec![vec![row("source.t")]]);
    let err = r
        .check_tables_with_registered_tasks(
            &Context::background(),
            6,
            &[],
            std::slice::from_ref(&t),
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("table test.t cannot be restored by current task with ID 6 because it is already being restored by task (restoreId: 5"),
        "{err}"
    );
    // The routed row's source filter, not its wildcard, decides.
    se.script(vec![vec![row("other.t")]]);
    r.check_tables_with_registered_tasks(&Context::background(), 6, &[], &[t])
        .unwrap();
}

/// Go `TestRestoreRegistryRouteSchemaReadiness`.
#[test]
fn route_schema_readiness() {
    let names = [
        "filter_strings",
        "filter_hash",
        "source_filter_strings",
        "route_strings",
        "route_hash",
        "start_ts",
        "restored_ts",
        "upstream_cluster_id",
        "with_sys_table",
        "cmd",
    ];
    let columns = names
        .iter()
        .enumerate()
        .map(|(offset, n)| ColumnInfo {
            name: CiString::new(*n),
            offset: offset as i64,
            state: SchemaState::PUBLIC,
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let index = |cols: &[(&str, i64)], unique: bool| IndexInfo {
        name: CiString::new(RESTORE_REGISTRY_ROUTE_INDEX_NAME),
        state: SchemaState::PUBLIC,
        unique,
        columns: cols
            .iter()
            .map(|(n, l)| IndexColumn {
                name: CiString::new(*n),
                length: *l,
                ..Default::default()
            })
            .collect::<Vec<_>>()
            .into(),
        ..Default::default()
    };
    let table = |indices: Vec<IndexInfo>, columns: Vec<ColumnInfo>| TableInfo {
        columns: columns.into(),
        indices: indices.into(),
        ..Default::default()
    };
    let good = RESTORE_REGISTRY_ROUTE_INDEX_COLUMNS;
    assert!(has_restore_registry_route_schema(&table(
        vec![index(&good, true)],
        columns.clone()
    )));
    let legacy = IndexInfo {
        name: CiString::new(RESTORE_REGISTRY_LEGACY_INDEX_NAME),
        state: SchemaState::PUBLIC,
        unique: true,
        ..Default::default()
    };
    assert!(!has_restore_registry_route_schema(&table(
        vec![index(&good, true), legacy],
        columns.clone()
    )));
    let mut renamed = good;
    renamed[1].0 = "start_ts";
    assert!(!has_restore_registry_route_schema(&table(
        vec![index(&renamed, true)],
        columns.clone()
    )));
    let mut unspecified = good;
    unspecified[6].1 = -1;
    assert!(!has_restore_registry_route_schema(&table(
        vec![index(&unspecified, true)],
        columns.clone()
    )));
    assert!(!has_restore_registry_route_schema(&table(
        vec![index(&good, false)],
        columns.clone()
    )));
    let mut write_only = columns;
    write_only[4].state = SchemaState::WRITE_ONLY;
    assert!(!has_restore_registry_route_schema(&table(
        vec![index(&good, true)],
        write_only
    )));
}

/// Go `checkForTableConflicts`: a table another task's filter covers is
/// refused.
#[test]
fn table_conflicts_with_a_registered_task() {
    let db = tidb_model::DBInfo {
        id: 1,
        name: CiString::new("test"),
        ..Default::default()
    };
    let t = metautil::Table::with_schema(
        db.clone(),
        TableInfo {
            id: 2,
            name: CiString::new("t"),
            ..Default::default()
        },
    );
    let reg = RegistrationInfoWithID {
        info: RegistrationInfo {
            filter_strings: vec!["test.*".into()],
            cmd: "Restore".into(),
            ..Default::default()
        },
        restore_id: 5,
    };
    let identity = nameroute::parse(&[] as &[&str]).unwrap();
    let f = tidb_table_filter::parse(&["test.*"]).unwrap();
    let err = check_for_table_conflicts(
        &[],
        std::slice::from_ref(&t),
        &reg,
        f.as_ref(),
        &identity,
        &identity,
        6,
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("table test.t cannot be restored by current task with ID 6"),
        "{err}"
    );
    let other = tidb_table_filter::parse(&["other.*"]).unwrap();
    check_for_table_conflicts(&[], &[t], &reg, other.as_ref(), &identity, &identity, 6).unwrap();
}
