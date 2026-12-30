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

//! Table AFFINITY and the ENGINE_ATTRIBUTE storage classes, as
//! `ddl/affinity.test` and `ddl/storage_class.test` record.

use crate::tests_support::row_text;
use crate::Session;

fn code(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session
        .run(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql} was accepted"))
        .to_mysql_error();
    (error.code, error.message)
}

fn create_text(session: &mut Session, table: &str) -> String {
    row_text(session.run(&format!("show create table {table}")))[0][1].clone()
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

/// Go `config.UpdateGlobal(... EnableStorageClass ...)` under
/// `defer config.RestoreFunc()()`: the guard restores the config.
struct RestoreConfig(Box<dyn Fn()>);

impl Drop for RestoreConfig {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn set_enable_storage_class(enabled: bool) {
    tidb_config::config_tree::config::update_global(|conf| conf.enable_storage_class = enabled);
}

fn with_storage_class(enabled: bool) -> RestoreConfig {
    let restore = RestoreConfig(Box::new(tidb_config::config_tree::config::restore_func()));
    set_enable_storage_class(enabled);
    restore
}

/// Go `handleTableOptions`, `validateTableAffinity` and the partition DDL
/// refusals for a table with AFFINITY.
#[test]
fn affinity_reads_back_and_refuses_what_go_refuses() {
    let mut session = Session::new();
    session
        .run("create table t1 (a int) affinity = 'TABLE'")
        .unwrap();
    session
        .run("create table tp1 (a int) affinity = 'partition' partition by range (a) (partition p0 values less than (10), partition p1 values less than (20))")
        .unwrap();
    assert!(create_text(&mut session, "t1").contains(" /*T![affinity] AFFINITY='table' */"));
    assert_eq!(
        rows(
            &mut session,
            "select table_name, tidb_affinity from information_schema.tables where table_schema = database() and table_name in ('t1', 'tp1') order by table_name"
        ),
        vec![vec!["t1", "table"], vec!["tp1", "partition"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select table_name, partition_name, tidb_affinity from information_schema.partitions where table_schema = database() and table_name in ('t1', 'tp1') order by table_name, partition_name"
        ),
        vec![
            vec!["t1", "NULL", "table"],
            vec!["tp1", "p0", "partition"],
            vec!["tp1", "p1", "partition"],
        ]
    );
    assert_eq!(
        code(
            &mut session,
            "create table tx (a int) affinity = 'invalid_affinity'"
        ),
        (8266, "Invalid AFFINITY 'invalid_affinity'".to_owned())
    );
    assert_eq!(
        code(&mut session, "alter table t1 affinity = 'partition'"),
        (
            8266,
            "Can not set AFFINITY='partition' on a non-partition table.".to_owned()
        )
    );
    assert_eq!(
        code(
            &mut session,
            "create temporary table temp1 (a int) affinity = 'table'"
        ),
        (
            8266,
            "Can not set AFFINITY on a temporary table.".to_owned()
        )
    );
    assert_eq!(
        code(
            &mut session,
            "alter table tp1 add partition (partition p2 values less than (30))"
        ),
        (
            8200,
            "Unsupported ADD PARTITION of a table with AFFINITY option".to_owned()
        )
    );
    session.run("alter table t1 affinity = 'none'").unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select tidb_affinity from information_schema.tables where table_schema = database() and table_name = 't1'"
        ),
        vec![vec!["NULL"]]
    );
}

/// Go `handleEngineAttributeForCreateTable`, `onModifyTableEngineAttribute`
/// and `GetSimpleTableStorageClassForShowCreate`.
#[test]
fn table_storage_class_follows_the_engine_attribute() {
    let _config = with_storage_class(true);
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    let table_class = |session: &mut Session| {
        rows(
            session,
            "select tidb_storage_class from information_schema.tables where table_schema = database() and table_name = 't'",
        )[0][0]
            .clone()
    };
    assert_eq!(table_class(&mut session), "");
    session
        .run(r#"alter table t ENGINE_ATTRIBUTE = '{"storage_class": "ia"}'"#)
        .unwrap();
    assert_eq!(table_class(&mut session), "IA");
    assert!(create_text(&mut session, "t").contains(") ENGINE=InnoDB STORAGE_CLASS='IA' DEFAULT"));
    session
        .run(r#"alter table t ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"STANDARD", "transitions":[{"tier":"IA", "after_days":30}]}}'"#)
        .unwrap();
    assert_eq!(
        table_class(&mut session),
        r#"{"tier":"STANDARD","transitions":[{"tier":"IA","after_days":30,"after_seconds":0}]}"#
    );
    assert!(create_text(&mut session, "t").contains(
        r#"ENGINE=InnoDB ENGINE_ATTRIBUTE='{"storage_class": {"tier":"STANDARD", "transitions":[{"tier":"IA", "after_days":30}]}}' DEFAULT"#
    ));
    session
        .run("alter table t storage_class = 'standard'")
        .unwrap();
    assert_eq!(table_class(&mut session), "STANDARD");
    assert_eq!(
        code(
            &mut session,
            r#"create table u (a int) ENGINE_ATTRIBUTE = '{"storage_class": "AI"}'"#
        ),
        (
            8271,
            "Invalid storage class: invalid storage class tier: AI".to_owned()
        )
    );
    assert_eq!(
        code(
            &mut session,
            r#"create table u (a int) ENGINE_ATTRIBUTE = '{' ENGINE_ATTRIBUTE = '{"storage_class": "IA"}'"#
        ),
        (
            8270,
            "Invalid engine attribute format: 'unexpected end of JSON input'".to_owned()
        )
    );
    assert_eq!(
        code(
            &mut session,
            r#"alter table t STORAGE_CLASS = 'STANDARD', ENGINE_ATTRIBUTE = '{"storage_class": "IA"}'"#
        ),
        (
            8271,
            "Invalid storage class: can not specify 'ENGINE_ATTRIBUTE' and 'STORAGE_CLASS' together"
                .to_owned()
        )
    );
}

/// Go `BuildStorageClassForPartitions`: scoped definitions pick partitions
/// by name, RANGE bound or LIST value, and an added partition resolves
/// against the table's attribute.
#[test]
fn partition_storage_classes_follow_their_scope() {
    let _config = with_storage_class(true);
    let mut session = Session::new();
    let classes = |session: &mut Session| {
        rows(
            session,
            "select partition_name, tidb_storage_class from information_schema.partitions where table_schema = database() and table_name = 't' order by partition_ordinal_position",
        )
    };
    session
        .run(r#"create table t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "names_in":["p0", "P1"]}}' partition by range (id) (partition p0 values less than (100))"#)
        .unwrap();
    session
        .run("alter table t add partition (partition p1 values less than (200), partition p2 values less than (300))")
        .unwrap();
    assert_eq!(
        classes(&mut session),
        vec![vec!["p0", "IA"], vec!["p1", "IA"], vec!["p2", "STANDARD"]]
    );
    assert_eq!(
        code(
            &mut session,
            r#"alter table t ENGINE_ATTRIBUTE = '[{"tier":"IA"}]'"#
        ),
        (
            8270,
            "Invalid engine attribute format: 'json: cannot unmarshal array into Go value of type model.EngineAttribute'".to_owned()
        )
    );
    session
        .run(r#"alter table t ENGINE_ATTRIBUTE = '{"storage_class": [{"tier":"IA", "less_than":"200"}, {"tier":"STANDARD"}]}'"#)
        .unwrap();
    assert_eq!(
        classes(&mut session),
        vec![vec!["p0", "IA"], vec!["p1", "IA"], vec!["p2", "STANDARD"]]
    );

    session.run("drop table t").unwrap();
    session
        .run(r#"create table t (a int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "values_in":["2"]}}' partition by list (a) (partition p0 values in (1), partition p1 values in (2))"#)
        .unwrap();
    assert_eq!(
        classes(&mut session),
        vec![vec!["p0", "STANDARD"], vec!["p1", "IA"]]
    );
    session.run("drop table t").unwrap();
    assert_eq!(
        code(
            &mut session,
            r#"create table t (a int, b int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"(2,2)"}}' partition by range columns (a, b) (partition p0 values less than (1,1), partition p1 values less than (2,2))"#
        ),
        (
            8271,
            "Invalid storage class: 'less_than' only supports single-column RANGE partitions"
                .to_owned()
        )
    );
    assert_eq!(
        code(
            &mut session,
            r#"create table t (a int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "names_in":["p0"]}}' partition by hash (a) partitions 2"#
        ),
        (
            8271,
            "Invalid storage class: partition-scoped storage_class does not support HASH or KEY partitions"
                .to_owned()
        )
    );
    session
        .run(r#"create table t (d date) STORAGE_CLASS = 'IA' partition by range columns (d) (partition p0 values less than ('2025-01-01'), partition p1 values less than (maxvalue))"#)
        .unwrap();
    assert_eq!(
        classes(&mut session),
        vec![vec!["p0", "IA"], vec!["p1", "IA"]]
    );
    session
        .run(r#"alter table t ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"2025-01-01"}}'"#)
        .unwrap();
    assert_eq!(
        classes(&mut session),
        vec![vec!["p0", "IA"], vec!["p1", "STANDARD"]]
    );
}

/// Go `mockPDCliForAffinity` as `TestShowAffinityPrivilege` uses it: records
/// each group lookup and answers no group.
#[derive(Default)]
struct RecordingAffinityClient {
    gets: tidb_goruntime::sync::Mutex<Vec<Vec<String>>>,
    get_alls: std::sync::atomic::AtomicUsize,
}

impl tidb_domain_affinity::PdAffinityClient for RecordingAffinityClient {
    fn create_affinity_groups(
        &self,
        _: &tidb_domain_affinity::AffinityGroups,
        _: bool,
        _: &std::collections::BTreeMap<String, String>,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        Ok(Default::default())
    }
    fn get_affinity_groups(
        &self,
        ids: &[String],
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        self.gets.lock().unwrap().push(ids.to_vec());
        Ok(Default::default())
    }
    fn get_affinity_groups_by_prefix(
        &self,
        _: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        self.get_alls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Default::default())
    }
    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_region_label_rules_by_ids(
        &self,
        _: &[String],
    ) -> Result<Vec<tidb_domain_affinity::LabelRule>, tidb_domain_affinity::PdHttpError> {
        unreachable!("GetRegionLabelRulesByIDs")
    }

    fn update_affinity_group_policies(
        &self,
        _: &[String],
        _: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        Ok(Default::default())
    }
    fn batch_delete_affinity_groups(&self, _: &[String], _: bool) -> Result<(), tidb_domain_affinity::PdHttpError> {
        Ok(())
    }
}

/// Go master `TestShowAffinityPrivilege` (0103aff49f9): SHOW AFFINITY lists
/// only the tables the user holds some privilege on (`mysql.AllPrivMask`, as
/// SHOW PLACEMENT does), and asks PD for exactly those tables' groups.
#[test]
fn show_affinity_lists_only_visible_tables() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = crate::tests_support::authenticated_session(&registry, "root", "%");
    for sql in [
        "create database secret_db",
        "create database pub_db",
        "create table secret_db.secret_t (id int) affinity='table'",
        "create table pub_db.part_t (id int) affinity='partition' partition by range (id) (partition p0 values less than (100), partition p1 values less than maxvalue)",
        "create user nopriv",
    ] {
        root.run(sql).unwrap();
    }
    let user = |root: &Session| crate::tests_support::session_as(&registry, root.shared_catalog(), "nopriv", "%");
    let mut nopriv = user(&root);
    let client = std::sync::Arc::new(RecordingAffinityClient::default());
    let restore = tidb_domain_affinity::set_pd_client_for_test(Some(
        std::sync::Arc::clone(&client) as std::sync::Arc<dyn tidb_domain_affinity::PdAffinityClient>,
    ));
    assert!(rows(&mut nopriv, "show placement").is_empty());
    assert!(rows(&mut nopriv, "show databases like '%_db'").is_empty());
    assert!(rows(&mut nopriv, "show affinity").is_empty());
    // Row visibility, and no PD request at all.
    assert!(client.gets.lock().unwrap().is_empty());
    assert_eq!(client.get_alls.load(std::sync::atomic::Ordering::SeqCst), 0);
    let table_id = rows(&mut root, "select tidb_table_id from information_schema.tables where table_schema = 'pub_db' and table_name = 'part_t'")[0][0].clone();
    let codec = root.region_store().keyspace();
    let ids: Vec<String> = rows(
        &mut root,
        "select tidb_partition_id from information_schema.partitions where table_schema = 'pub_db' and table_name = 'part_t' order by partition_ordinal_position",
    )
    .into_iter()
    .map(|row| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, table_id.parse().unwrap(), row[0].parse().unwrap()))
    .collect();

    let visible = |session: &mut Session| {
        for sql in ["show affinity", "show affinity like 'part%'", "show affinity where Table_name = 'part_t'"] {
            let mut got = rows(session, sql);
            got.sort();
            let row = |partition: &str| {
                let mut row = vec!["pub_db".to_owned(), "part_t".to_owned(), partition.to_owned()];
                row.extend(std::iter::repeat_n("NULL".to_owned(), 6));
                row
            };
            assert_eq!(got, vec![row("p0"), row("p1")], "{sql}");
        }
        let gets = std::mem::take(&mut *client.gets.lock().unwrap());
        assert_eq!(gets, vec![ids.clone(); 3], "one lookup of exactly the visible groups per SHOW");
        assert_eq!(client.get_alls.load(std::sync::atomic::Ordering::SeqCst), 0);
    };
    root.run("grant select on pub_db.part_t to nopriv").unwrap();
    visible(&mut user(&root));
    root.run("revoke select on pub_db.part_t from nopriv").unwrap();
    for sql in [
        "create role affinity_reader",
        "grant select on pub_db.part_t to affinity_reader",
        "grant affinity_reader to nopriv",
    ] {
        root.run(sql).unwrap();
    }
    let mut with_role = user(&root);
    with_role.run("set role affinity_reader").unwrap();
    visible(&mut with_role);
    restore();
}

/// Go `mockPDCliForAffinity` as `TestShowAffinityColumns` and
/// `TestShowAffinityNullStatus` script it: answers each lookup from `states`
/// and records it.
#[derive(Default)]
struct ScriptedAffinityClient {
    states: tidb_goruntime::sync::Mutex<tidb_domain_affinity::AffinityGroupStates>,
    gets: tidb_goruntime::sync::Mutex<Vec<Vec<String>>>,
}

impl tidb_domain_affinity::PdAffinityClient for ScriptedAffinityClient {
    fn create_affinity_groups(
        &self,
        _: &tidb_domain_affinity::AffinityGroups,
        _: bool,
        _: &std::collections::BTreeMap<String, String>,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        unreachable!("SHOW AFFINITY creates no group")
    }
    fn get_affinity_groups(
        &self,
        ids: &[String],
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        self.gets.lock().unwrap().push(ids.to_vec());
        let states = self.states.lock().unwrap();
        Ok(ids.iter().filter_map(|id| states.get(id).map(|state| (id.clone(), state.clone()))).collect())
    }
    fn get_affinity_groups_by_prefix(
        &self,
        _: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        unreachable!("SHOW AFFINITY asks for the groups it shows")
    }
    /// Go's embedded nil `pdhttp.Client`: never called.
    fn get_region_label_rules_by_ids(
        &self,
        _: &[String],
    ) -> Result<Vec<tidb_domain_affinity::LabelRule>, tidb_domain_affinity::PdHttpError> {
        unreachable!("GetRegionLabelRulesByIDs")
    }

    fn update_affinity_group_policies(
        &self,
        _: &[String],
        _: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        unreachable!("SHOW AFFINITY sets no policy")
    }
    fn batch_delete_affinity_groups(&self, _: &[String], _: bool) -> Result<(), tidb_domain_affinity::PdHttpError> {
        unreachable!("SHOW AFFINITY deletes no group")
    }
}

fn affinity_state(
    leader: u64,
    voters: &[u64],
    policy: &str,
    phase: &str,
    regions: i64,
    affinity_regions: i64,
) -> tidb_domain_affinity::AffinityGroupState {
    let mut state = tidb_domain_affinity::AffinityGroupState::default();
    state.affinity_group.leader_store_id = leader;
    state.affinity_group.voter_store_ids = voters.to_vec();
    state.affinity_group.balance_policy = policy.to_owned();
    state.phase = phase.to_owned();
    state.region_count = regions;
    state.affinity_region_count = affinity_regions;
    state
}

fn table_id(session: &mut Session, table: &str) -> i64 {
    rows(
        session,
        &format!("select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = '{table}'"),
    )[0][0]
        .parse()
        .unwrap()
}

/// Go `TestShowAffinityColumns` (Go master dae13f380e6): the PD state of
/// each group, `Balance_policy` included -- `auto` when PD reports none --
/// and a lookup of exactly the shown groups.
#[test]
fn show_affinity_columns() {
    let mut session = Session::new();
    session.run("create table t1 (id int) affinity='table'").unwrap();
    let codec = session.region_store().keyspace();
    let group_id = tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, table_id(&mut session, "t1"));
    let client = std::sync::Arc::new(ScriptedAffinityClient::default());
    client.states.lock().unwrap().insert(group_id.clone(), affinity_state(1, &[1, 2, 3], "", "stable", 10, 9));
    let restore = tidb_domain_affinity::set_pd_client_for_test(Some(
        std::sync::Arc::clone(&client) as std::sync::Arc<dyn tidb_domain_affinity::PdAffinityClient>,
    ));
    let shown = rows(&mut session, "show affinity");
    assert_eq!(shown, vec![vec!["test", "t1", "NULL", "1", "1,2,3", "Stable", "10", "9", "auto"]]);

    session
        .run("create table t2 (id int) affinity='partition' partition by range (id) (partition p0 values less than (100), partition p1 values less than maxvalue)")
        .unwrap();
    assert_eq!(rows(&mut session, "show affinity like 't1'"), shown);
    let partitioned = table_id(&mut session, "t2");
    let partition_ids: Vec<String> = rows(
        &mut session,
        "select tidb_partition_id from information_schema.partitions where table_schema = 'test' and table_name = 't2' order by partition_ordinal_position",
    )
    .into_iter()
    .map(|row| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, partitioned, row[0].parse().unwrap()))
    .collect();
    {
        let mut states = client.states.lock().unwrap();
        states.insert(partition_ids[0].clone(), affinity_state(1, &[1, 2, 3], "auto", "stable", 10, 9));
        states.insert(partition_ids[1].clone(), affinity_state(4, &[4, 5, 6], "fixed", "preparing", 20, 7));
    }
    let mut got = rows(&mut session, "show affinity like 't2'");
    got.sort();
    assert_eq!(
        got,
        vec![
            vec!["test", "t2", "p0", "1", "1,2,3", "Stable", "10", "9", "auto"],
            vec!["test", "t2", "p1", "4", "4,5,6", "Preparing", "20", "7", "fixed"],
        ]
    );
    // No matching tables must not issue a PD request (including a full scan).
    assert!(rows(&mut session, "show affinity like 'missing'").is_empty());
    assert_eq!(
        *client.gets.lock().unwrap(),
        vec![vec![group_id.clone()], vec![group_id], partition_ids]
    );
    restore();
}

/// Go `TestShowAffinityNullStatus` (Go master dae13f380e6): a group PD does
/// not hold shows native NULL in every PD column, `Balance_policy` included.
#[test]
fn show_affinity_null_status() {
    let mut session = Session::new();
    session.run("create table t1 (id int) affinity='table'").unwrap();
    let codec = session.region_store().keyspace();
    let group_id = tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, table_id(&mut session, "t1"));
    let client = std::sync::Arc::new(ScriptedAffinityClient::default());
    let restore = tidb_domain_affinity::set_pd_client_for_test(Some(
        std::sync::Arc::clone(&client) as std::sync::Arc<dyn tidb_domain_affinity::PdAffinityClient>,
    ));
    let mut row = vec!["test".to_owned(), "t1".to_owned()];
    row.extend(std::iter::repeat_n("NULL".to_owned(), 7));
    assert_eq!(rows(&mut session, "show affinity where Balance_policy is null"), vec![row]);
    assert_eq!(*client.gets.lock().unwrap(), vec![vec![group_id]]);
    restore();
}

/// Go `TestShowAffinityCrossDatabaseRename` (Go master dae13f380e6): a
/// table renamed into another database shows under its new database only.
#[test]
fn show_affinity_cross_database_rename() {
    let mut session = Session::new();
    for sql in [
        "create database z_db",
        "create database a_db",
        "create table z_db.t1(a int) affinity='table'",
        "insert into z_db.t1 values(1),(2)",
    ] {
        session.run(sql).unwrap();
    }
    let before = rows(&mut session, "show affinity where Db_name='z_db'");
    assert_eq!(before.len(), 1);
    session.run("rename table z_db.t1 to a_db.t1").unwrap();
    let after = rows(&mut session, "show affinity where Db_name='a_db'");
    assert_eq!(after.len(), 1);
    assert_eq!(after[0][0], "a_db");
    assert_eq!(before[0][1..], after[0][1..]);
    assert!(rows(&mut session, "show affinity where Db_name='z_db'").is_empty());
    assert_eq!(rows(&mut session, "select * from a_db.t1 order by a"), vec![vec!["1"], vec!["2"]]);
}

/// A session-local temporary table with the same name as a persistent
/// affinity table must not hide the persistent table from `SHOW AFFINITY`
/// (Go `e.is.ListTablesWithSpecialAttribute`).
#[test]
fn show_affinity_not_hidden_by_local_temporary_table() {
    let mut session = Session::new();
    session.run("create table t1 (id int) affinity='table'").unwrap();
    session.run("create temporary table t1 (id int)").unwrap();
    let shown = rows(&mut session, "show affinity");
    assert_eq!(shown.len(), 1);
    assert_eq!(&shown[0][..3], &["test", "t1", "NULL"]);
}

/// Go `TestStorageClassAdmission` (8936d7bdcb1): storage-class DDL needs
/// `enable-storage-class`; existing storage-class tables keep working.
#[test]
fn storage_class_admission() {
    let _config = with_storage_class(false);
    let mut session = Session::new();
    // Admission is controlled only by the server configuration.
    assert_eq!(code(&mut session, "SET GLOBAL tidb_enable_storage_class = ON").0, 1193);

    let options = [
        "STORAGE_CLASS = 'IA'",
        r#"ENGINE_ATTRIBUTE = '{"storage_class":"ia"}'"#,
        r#"ENGINE_ATTRIBUTE = '{"storage_class":{"tier":"STANDARD","transitions":[{"tier":"IA","after_days":30}]}}'"#,
        r#"ENGINE_ATTRIBUTE = '{"storage_class":[{"tier":"STANDARD"},{"tier":"IA","names_in":["p1"]}]}'"#,
        // A policy targeting a future partition must also require admission.
        r#"ENGINE_ATTRIBUTE = '{"storage_class":{"tier":"IA","names_in":["future"]}}'"#,
        "STORAGE_CLASS = 'STANDARD'",
        r#"ENGINE_ATTRIBUTE = '{"storage_class":"STANDARD"}'"#,
        r#"ENGINE_ATTRIBUTE = '{"storage_class":{"tier":"STANDARD","names_in":["future"]}}'"#,
    ];
    let partition = " PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))";
    let denied = |session: &mut Session, sql: &str| {
        let (_, message) = code(session, sql);
        assert!(message.contains("enable-storage-class"), "{sql}: {message}");
    };
    session.run(&format!("CREATE TABLE existing (id INT){partition}")).unwrap();
    for option in options {
        denied(&mut session, &format!("CREATE TABLE denied (id INT) {option}{partition}"));
        denied(&mut session, &format!("ALTER TABLE existing {option}"));
    }

    // Reject before other options in the same ALTER statement can take effect.
    denied(&mut session, "ALTER TABLE existing COMMENT='changed' STORAGE_CLASS='IA'");
    assert_eq!(
        rows(&mut session, "SELECT table_comment FROM information_schema.tables WHERE table_schema='test' AND table_name='existing'"),
        vec![vec![""]]
    );
    // Go `alterTable` resolves the table and checks the cross-spec conflict
    // before any specification's admission.
    assert_eq!(
        code(&mut session, "ALTER TABLE nonexist COMMENT='changed' STORAGE_CLASS='IA'"),
        (1146, "Table 'test.nonexist' doesn't exist".to_owned())
    );
    assert_eq!(
        code(&mut session, r#"ALTER TABLE existing ENGINE_ATTRIBUTE = '{"storage_class": "STANDARD"}', STORAGE_CLASS = 'IA'"#),
        (8271, "Invalid storage class: can not specify 'ENGINE_ATTRIBUTE' and 'STORAGE_CLASS' together".to_owned())
    );
    denied(&mut session, "ALTER TABLE existing ADD COLUMN v INT, STORAGE_CLASS='IA'");
    assert_eq!(
        rows(&mut session, "SELECT column_name FROM information_schema.columns WHERE table_schema='test' AND table_name='existing'"),
        vec![vec!["id"]]
    );

    set_enable_storage_class(true);
    for option in options {
        session.run(&format!("CREATE TABLE admitted (id INT) {option}{partition}")).unwrap();
        session.run(&format!("ALTER TABLE existing {option}")).unwrap();
        session.run("DROP TABLE admitted").unwrap();
    }
    session.run(&format!("CREATE TABLE ia (id INT) STORAGE_CLASS='IA'{partition}")).unwrap();
    session.run(&format!("CREATE TABLE scheduled (id INT) {}", options[2])).unwrap();
    session.run(&format!("CREATE TABLE future (id INT) {}{partition}", options[4])).unwrap();
    session.run("CREATE TABLE standard (id INT) STORAGE_CLASS='STANDARD'").unwrap();
    session.run("CREATE TABLE copied LIKE ia").unwrap();
    session.run("DROP TABLE copied").unwrap();
    set_enable_storage_class(false);
    for table in ["ia", "scheduled", "future", "standard"] {
        denied(&mut session, &format!("CREATE TABLE copied LIKE {table}"));
        assert!(!rows(&mut session, &format!("SHOW CREATE TABLE {table}")).is_empty());
    }
    session.run("INSERT INTO ia VALUES (1)").unwrap();
    assert_eq!(rows(&mut session, "SELECT * FROM ia"), vec![vec!["1"]]);
    session.run("ALTER TABLE ia ADD COLUMN v INT DEFAULT 7").unwrap();
    session.run("ALTER TABLE ia ADD PARTITION (PARTITION p2 VALUES LESS THAN (30))").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT tidb_storage_class FROM information_schema.partitions WHERE table_schema='test' AND table_name='ia' AND partition_name='p2'"),
        vec![vec!["IA"]]
    );
    session.run("ALTER TABLE future ADD PARTITION (PARTITION future VALUES LESS THAN (30))").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT tidb_storage_class FROM information_schema.partitions WHERE table_schema='test' AND table_name='future' AND partition_name='future'"),
        vec![vec!["IA"]]
    );
    // Returning to STANDARD also requires explicit storage-class admission.
    denied(&mut session, "ALTER TABLE ia STORAGE_CLASS='STANDARD'");
    denied(&mut session, r#"ALTER TABLE scheduled ENGINE_ATTRIBUTE = '{"storage_class":"STANDARD"}'"#);
    session.run("CREATE TABLE plain (id INT)").unwrap();
    session.run("CREATE TABLE plain_copy LIKE plain").unwrap();
    set_enable_storage_class(true);
    session.run("ALTER TABLE ia STORAGE_CLASS='STANDARD'").unwrap();
    session.run(r#"ALTER TABLE scheduled ENGINE_ATTRIBUTE = '{"storage_class":"STANDARD"}'"#).unwrap();
    session.run("CREATE TABLE standard_copy LIKE standard").unwrap();
    assert_eq!(rows(&mut session, "SELECT * FROM ia"), vec![vec!["1", "7"]]);
}
