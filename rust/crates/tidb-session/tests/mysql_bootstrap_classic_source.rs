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

//! The Classic kernel's bootstrap layout, against what a classic Go
//! `tidb-server --store=unistore` bootstrap leaves behind.
//!
//! The fixtures under `tests/data` are read off that server:
//! `mysql_bootstrap_classic_tableinfos.json` is the `TableInfo` of every
//! `mysql.*` and `sys.*` table from its `/schema/<db>` status endpoint, and
//! `mysql_bootstrap_classic_jobs.json` is the envelope of each of the 64 rows
//! `mysql.tidb_ddl_history` holds after bootstrap. Go master 727915525b9
//! (re-captured 2026-12-05 from a testkit mock store, `meta.ListTables` and
//! `mysql.tidb_ddl_history`): `mysql` is database 1, `sys` is 2, the 59
//! `mysql.*` tables are the even ids 4..=120 and each table's job is the odd
//! id after it, the two views are 122 and 124, `test` is 126, the resource
//! group job is 128 and the first user object is 129; `ADMIN SHOW DDL`
//! reports schema version 64, one per job.

use std::collections::BTreeMap;

use serde_json::Value;
use tidb_datatype::{Time, TimeType};
use tidb_infoschema::cluster_catalog::{
    load_info_schema, ClusterCatalogError, MetaPairs, MetaSnapshot,
};
use tidb_ddl::cluster_ddl::add_index::AddIndexSubmission;
use tidb_ddl::cluster_ddl::{plan_persisted_ddl_job_step, PersistedDdlJobPlan};
use tidb_session::mysql_bootstrap::{
    plan_mysql_bootstrap_with_layout, BootstrapEnvironment, BootstrapLayout, BootstrapWrite,
};
use tidb_meta::key;
use tidb_metadef::BOOTSTRAP_TABLES;
use tidb_kv::transaction::{BufferMutation, BufferMutationOp};

const GO_TABLE_INFOS: &str = include_str!("data/mysql_bootstrap_classic_tableinfos.json");
const GO_JOBS: &str = include_str!("data/mysql_bootstrap_classic_jobs.json");


fn environment() -> BootstrapEnvironment {
    BootstrapEnvironment {
        system_tz: "Asia/Shanghai".to_owned(),
        new_collation_enabled: true,
        cluster_id: 1,
        current_timestamp: Time::from_date_checked(
            2026,
            10,
            21,
            6,
            12,
            55,
            0,
            TimeType::Timestamp,
            0,
        )
        .expect("a fixed calendar date is a valid timestamp"),
        ddl_table_version: 0,
    }
}

#[derive(Clone, Default)]
struct MetaStore {
    pairs: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MetaSnapshot for MetaStore {
    fn get(&mut self, raw_key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        Ok(self.pairs.get(raw_key).cloned())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        Ok(self
            .pairs
            .range(prefix.to_vec()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect())
    }
}

fn apply_mutations(store: &mut MetaStore, mutations: &[BufferMutation]) {
    for mutation in mutations {
        match mutation.kind() {
            BufferMutationOp::Set => {
                store
                    .pairs
                    .insert(mutation.key().to_vec(), mutation.value().to_vec());
            }
            BufferMutationOp::Delete => {
                store.pairs.remove(mutation.key());
            }
            BufferMutationOp::Lock => {}
        }
    }
}

fn bootstrapped_with(layout: BootstrapLayout) -> (MetaStore, BootstrapWrite) {
    let mut store = MetaStore::default();
    let write = plan_mysql_bootstrap_with_layout(
        &mut store,
        467_996_279_696_261_139,
        &environment(),
        layout,
    )
    .expect("a fresh keyspace bootstraps");
    apply_mutations(&mut store, &write.mutations);
    (store, write)
}

fn int_key(store: &mut MetaStore, raw_key: Vec<u8>) -> i64 {
    let stored = store
        .get(&raw_key)
        .unwrap()
        .expect("the bootstrap wrote the counter");
    tidb_meta::value::parse_int_value(&stored).expect("an integer counter")
}

/// The classic bootstrap against Go's. Planning it is nearly all of the
/// time, so one test plans it once for every check.
#[test]
fn the_classic_bootstrap_is_the_go_one() {
    let bootstrapped = bootstrapped_with(BootstrapLayout::Classic);
    ids_and_versions_are_the_classic_go_ones(&bootstrapped);
    table_infos_are_what_the_classic_go_server_stores(&bootstrapped);
    history_rows_are_the_classic_go_jobs(&bootstrapped);
    no_job_state_outlives_the_bootstrap(&bootstrapped);
    the_first_user_table_is_128(&bootstrapped);
    a_second_classic_bootstrap_is_refused(&bootstrapped);
    a_keyspace_is_served_by_name(BootstrapLayout::Classic, bootstrapped.0);
}

fn ids_and_versions_are_the_classic_go_ones(bootstrapped: &(MetaStore, BootstrapWrite)) {
    let (mut store, write) = bootstrapped.clone();
    let catalog = load_info_schema(&mut store).expect("the bootstrapped catalog loads");
    let database = |name: &str| {
        catalog
            .schema_by_name(name)
            .unwrap_or_else(|| panic!("the bootstrap created {name}"))
    };
    assert_eq!(database("mysql").read().id, 1);
    assert_eq!(database("sys").read().id, 2);
    assert_eq!(database("test").read().id, 126);

    let mysql = database("mysql");
    let created = BOOTSTRAP_TABLES
        .iter()
        .filter(|table| !tidb_metadef::NEXT_GEN_ONLY_BOOTSTRAP_TABLES.contains(&table.name));
    for (position, table) in created.enumerate() {
        let stored = mysql
            .read().deprecated_tables
            .iter_deref()
            .find(|stored| stored.read().name.lowercase() == table.name)
            .unwrap_or_else(|| panic!("mysql.{} was created", table.name));
        let stored = stored.read();
        assert_eq!(stored.id, 4 + 2 * position as i64, "mysql.{}", table.name);
    }
    let view = |db: &str, name: &str| {
        database(db)
            .read().deprecated_tables
            .iter_deref()
            .find(|table| table.read().name.lowercase() == name)
            .unwrap_or_else(|| panic!("{db}.{name} was created"))
            .read().id
    };
    assert_eq!(view("mysql", "tidb_mdl_view"), 122);
    assert_eq!(view("sys", "schema_unused_indexes"), 124);
    // The DDL-owned tables keep their reserved ids under both kernels.
    assert_eq!(view("mysql", "tidb_ddl_job"), 281_474_976_710_654);
    assert_eq!(view("mysql", "tidb_ddl_notifier"), 281_474_976_710_648);

    // Go master (32438d055a8, `./gorun-master`): the last bootstrap job is
    // 127 at schema version 63; no resource-group job follows `test`.
    assert_eq!(catalog.schema_meta_version(), 63);
    assert_eq!(write.schema_version, 63);
    assert_eq!(int_key(&mut store, key::next_global_id_kv_key()), 127);
    // The next-gen-only storage-class table is not created on this kernel.
    assert!(mysql
        .read().deprecated_tables
        .iter_deref()
        .all(|table| !tidb_metadef::NEXT_GEN_ONLY_BOOTSTRAP_TABLES.contains(&table.read().name.lowercase().as_ref())));
    // `InitDDLTables` leaves no schema version of its own: version 1 is `sys`.
    let first_diff = store
        .get(&key::schema_diff_kv_key(1))
        .unwrap()
        .expect("version 1 has a diff");
    let first_diff = tidb_meta::value::get_schema_diff(&first_diff)
        .unwrap()
        .expect("a stored diff");
    assert_eq!(first_diff.schema_id, 2);
}

/// Every bootstrap table lowers to the `TableInfo` the classic server
/// stores, but for the creation timestamp and for one residual shared with
/// every Rust-created view: a view's empty index list is `[]`, not Go's nil.
fn table_infos_are_what_the_classic_go_server_stores(bootstrapped: &(MetaStore, BootstrapWrite)) {
    let (_, write) = bootstrapped.clone();
    let mut go: BTreeMap<String, Value> = serde_json::from_str(GO_TABLE_INFOS).unwrap();
    let mut seen = 0;
    for mutation in &write.mutations {
        let Ok((hash, field)) = tidb_tablecodec::table_key::decode_meta_key(mutation.key()) else {
            continue;
        };
        if !field.starts_with(b"Table:") || !hash.starts_with(b"DB:") {
            continue;
        }
        let mut info: Value = serde_json::from_slice(mutation.value()).unwrap();
        let database = match hash.as_slice() {
            b"DB:1" => "mysql",
            b"DB:2" => "sys",
            other => panic!("unexpected table under {}", String::from_utf8_lossy(other)),
        };
        let name = format!("{database}.{}", info["name"]["L"].as_str().unwrap());
        let mut expected = go
            .remove(&name)
            .unwrap_or_else(|| panic!("{name} is not a table of the classic Go bootstrap"));
        for value in [&mut info, &mut expected] {
            value["update_timestamp"] = Value::from(0);
            if value["index_info"] == Value::Array(Vec::new()) {
                value["index_info"] = Value::Null;
            }
        }
        assert_eq!(info, expected, "{name}");
        seen += 1;
    }
    assert_eq!(seen, 68);
    assert!(go.is_empty(), "never created: {:?}", go.keys());
}

/// One history row per job, carrying the envelope the classic server's does.
fn history_rows_are_the_classic_go_jobs(bootstrapped: &(MetaStore, BootstrapWrite)) {
    let (mut store, _) = bootstrapped.clone();
    let jobs = history_jobs(&mut store);
    let go: BTreeMap<String, Value> = serde_json::from_str(GO_JOBS).unwrap();
    assert_eq!(jobs.len(), go.len());
    for mut job in jobs {
        let expected = &go[&job.id.to_string()];
        let actual: Value = serde_json::from_slice(&job.encode(false).unwrap()).unwrap();
        for field in [
            "id",
            "type",
            "schema_id",
            "table_id",
            "schema_name",
            "table_name",
            "state",
            "schema_state",
            "version",
            "query",
            "sql_mode",
            "last_schema_version",
        ] {
            assert_eq!(actual[field], expected[field], "job {} `{field}`", job.id);
        }
        assert_eq!(
            actual["binlog"]["SchemaVersion"], expected["schema_version"],
            "job {}",
            job.id
        );
        assert_eq!(
            actual.get("involving_schema_info"),
            expected.get("involving_schema_info"),
            "job {}",
            job.id
        );
        // Go numbers the history from 1 in finishing order: the bootstrapping
        // owner's job scheduler's seqAllocator.
        assert_eq!(actual["seq_num"], expected["seq_num"], "job {}", job.id);
    }
}

/// Go leaves the job queue, the reorganization table, the MDL table and the
/// notifier empty once the bootstrap's jobs are done.
fn no_job_state_outlives_the_bootstrap(bootstrapped: &(MetaStore, BootstrapWrite)) {
    let (store, _) = bootstrapped.clone();
    for (name, id) in [
        ("tidb_ddl_job", 281_474_976_710_654_i64),
        ("tidb_ddl_reorg", 281_474_976_710_653),
        ("tidb_mdl_info", 281_474_976_710_651),
        ("tidb_ddl_notifier", 281_474_976_710_648),
    ] {
        let prefix = tidb_tablecodec::table_key::gen_table_prefix(id);
        assert!(
            store.pairs.keys().all(|key| !key.starts_with(&prefix)),
            "mysql.{name} must be empty"
        );
    }
}

/// The first statement after the bootstrap draws the ids Go's does: a table
/// 128 and its job 129 (Go master 32438d055a8, `./gorun-master`).
fn the_first_user_table_is_128(bootstrapped: &(MetaStore, BootstrapWrite)) {
    let (mut store, _) = bootstrapped.clone();
    let sql = "create table test.t1(a int primary key, b varchar(10))";
    let context = tidb_sessionctx::StmtContext::default().with_ddl_query(sql);
    let parsed = tidb_parser::parse(sql).unwrap();
    // Go `executor.CreateTable`: the table built from the statement, then
    // its job.
    let tidb_ast::Stmt::Ddl(ddl) = &parsed else { panic!("CREATE TABLE") };
    let tidb_ast::DdlStmt::CreateTable(create) = &**ddl else { panic!("CREATE TABLE") };
    let build =
        tidb_ddl::cluster_ddl::CreateTableBuild::new(create, "test", &ddl_context(&context))
            .unwrap();
    let submission = tidb_ddl::cluster_ddl::create_table::create_table_job(
        &mut store,
        "test",
        "t1",
        false,
        &build,
        &context,
        // A store without TiFlash.
        &|| Ok(0),
        467_996_279_696_262_000,
        false,
    )
    .unwrap();
    let Some(AddIndexSubmission::Job(mut spec, _)) = submission else {
        panic!("CREATE TABLE queues a job");
    };
    let row_ids = std::sync::Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default());
    // Go `GenGIDAndInsertJobsWithRetry`: the IDs, then `insertDDLJobs2Table`
    // on the submitting session.
    let sessions = tidb_session::ddl_session_pool::recorded::RecordedDdlSession::new(
        &mut store, row_ids.clone(),
    ).unwrap();
    let mut mutations =
        tidb_ddl_jobsubmit::plan_assign_global_ids(&mut store, std::slice::from_mut(&mut spec)).unwrap();
    sessions.insert_jobs(467_996_279_696_262_000, std::slice::from_mut(&mut spec)).unwrap();
    sessions.append_mutations(&mut mutations).unwrap();
    drop(sessions);
    apply_mutations(&mut store, &mutations);
    assert_eq!(spec.job.id, 129);
    let mut version = 0;
    for tick in 1..=2 {
        let sessions = tidb_session::ddl_session_pool::recorded::RecordedDdlSession::new(
            &mut store, row_ids.clone(),
        ).unwrap();
        let state = sessions.schema_state(129, true).unwrap();
        let plan = plan_persisted_ddl_job_step(
            &mut store,
            129,
            467_996_279_696_262_000 + tick,
            state,
            &|| tidb_vardef::defaults::DEF_TIDB_DDL_ERROR_COUNT_LIMIT,
        )
        .unwrap();
        let PersistedDdlJobPlan::Step(mut step) = plan else {
            panic!("the job needs a worker step");
        };
        sessions.append_writes(&mut step.write).unwrap();
        apply_mutations(&mut store, &step.write.mutations);
        version = version.max(step.write.schema_version);
    }
    assert_eq!(version, 64);
    let catalog = load_info_schema(&mut store).unwrap();
    let (database, table) = catalog.table_info_by_name("test", "t1").expect("t1 was created");
    let table = table.read();
    assert_eq!((database.read().id, table.id), (126, 128));
}

/// A node joining a bootstrapped cluster of either layout finds `mysql.*` by
/// name: the tables the DDL owner and the advisory locks use.
fn a_keyspace_is_served_by_name(layout: BootstrapLayout, mut store: MetaStore) {
    let catalog = load_info_schema(&mut store).expect("the catalog loads");
    catalog.table_info_by_name("mysql", "tidb_ddl_job").expect("mysql.tidb_ddl_job");
    catalog.table_info_by_name("mysql", "tidb_ddl_history").expect("mysql.tidb_ddl_history");

    let table = tidb_syssession::advisory_locks::find_system_table(&mut store, "advisory_locks")
        .unwrap()
        .expect("mysql.advisory_locks");
    if layout == BootstrapLayout::Classic {
        assert_eq!(table.id, 66);
    } else {
        assert_eq!(table.id, tidb_metadef::system::ADVISORY_LOCKS_TABLE_ID);
    }
}

#[test]
fn a_next_gen_keyspace_is_served_by_name() {
    a_keyspace_is_served_by_name(BootstrapLayout::NextGen, bootstrapped_with(BootstrapLayout::NextGen).0);
}

/// A bootstrapped keyspace is refused, and so is one whose `mysql` database
/// survived a bootstrap that died halfway: found by name, as no id is
/// reserved for it.
fn a_second_classic_bootstrap_is_refused(bootstrapped: &(MetaStore, BootstrapWrite)) {
    use tidb_session::mysql_bootstrap::BootstrapError;

    let (mut store, _) = bootstrapped.clone();
    let error =
        plan_mysql_bootstrap_with_layout(&mut store, 1, &environment(), BootstrapLayout::Classic)
            .expect_err("a bootstrapped keyspace is refused");
    assert!(
        matches!(error, BootstrapError::AlreadyPresent { .. }),
        "{error}"
    );

    let mut half = MetaStore::default();
    let database = tidb_model::DBInfo {
        id: 1,
        name: tidb_ast::CiString::new("mysql"),
        state: tidb_model::SchemaState::PUBLIC,
        ..tidb_model::DBInfo::default()
    };
    half.pairs.insert(
        key::database_kv_key(1),
        tidb_meta::value::serialize_db_info(&database).unwrap(),
    );
    let error =
        plan_mysql_bootstrap_with_layout(&mut half, 1, &environment(), BootstrapLayout::Classic)
            .expect_err("a half-bootstrapped keyspace is refused");
    assert!(
        matches!(error, BootstrapError::AlreadyPresent { .. }),
        "{error}"
    );
}

/// The shared session handle the DDL lowering keeps (Go's `sessionctx`).
fn ddl_context(context: &tidb_sessionctx::StmtContext) -> tidb_ddl::cluster_ddl::DdlContext {
    std::sync::Arc::new(context.clone())
}

/// The bootstrap's DDL history, read with SQL (Go `GetAllHistoryDDLJobs`).
fn history_jobs(store: &mut MetaStore) -> Vec<tidb_model::Job> {
    tidb_session::ddl_session_pool::recorded::RecordedDdlSession::new(
        store,
        std::sync::Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
    )
    .unwrap()
    .history_jobs()
    .unwrap()
}
