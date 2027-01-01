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

//! Keyspace identity and the Starter username policy
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §4.1, §6.1). Each
//! test changes the configured keyspace, the deploy mode or the
//! multi-keyspace mode, so it holds the serial lock through
//! [`ProcessModes`], which restores all three even when an assertion fails.

use prost::Message as _;
use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
use tidb_session::domain::mock_store::MockStoreDomain;
use tidb_session::Session;

use crate::support::testkit::{update_global_config, ConfigGuard};

/// The configured keyspace, deploy mode and multi-keyspace mode a test runs
/// under, restored on drop (the configuration by its guard, which also
/// holds the serial lock until the modes are back).
struct ProcessModes {
    deploy_mode: tidb_config_deploymode::Mode,
    multi_keyspace: bool,
    _config: ConfigGuard,
}

impl ProcessModes {
    fn set(keyspace: &str, deploy_mode: tidb_config_deploymode::Mode, multi_keyspace: bool) -> Self {
        let keyspace = keyspace.to_owned();
        let config = update_global_config(|config| config.keyspace_name = keyspace);
        let modes = Self {
            deploy_mode: tidb_config_deploymode::get(),
            multi_keyspace: tidb_keyspace::is_multi_keyspace_mode(),
            _config: config,
        };
        tidb_config_deploymode::set(deploy_mode).unwrap();
        tidb_keyspace::set_multi_keyspace_mode(multi_keyspace);
        modes
    }
}

impl Drop for ProcessModes {
    fn drop(&mut self) {
        tidb_keyspace::set_multi_keyspace_mode(self.multi_keyspace);
        let _ = tidb_config_deploymode::set(self.deploy_mode);
    }
}

fn cell_text(value: &tidb_datatype::Datum) -> String {
    if value.is_null() {
        return "NULL".to_owned();
    }
    String::from_utf8_lossy(&value.to_bytes().expect("a result cell")).into_owned()
}

/// The statement's rows as text cells.
fn row_text<E: std::fmt::Debug>(result: Result<tidb_session::StmtResult, E>) -> Vec<Vec<String>> {
    match result.unwrap() {
        tidb_session::StmtResult::Rows(rows) => {
            rows.into_iter().map(|row| row.iter().map(cell_text).collect()).collect()
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

/// Go `TestStarterUsernamePolicyInSimpleExec`
/// (`executor/test/simpletest/simple_test.go:43`): in Starter mode the
/// account statements require new names to carry the keyspace prefix and
/// resolve an unprefixed target to its prefixed account.
#[test]
fn starter_username_policy_in_simple_exec() {
    if !tidb_config_kerneltype::is_next_gen() {
        // The starter deploy mode exists only in the nextgen kernel.
        return;
    }
    let _modes = ProcessModes::set("SYSTEM", tidb_config_deploymode::Mode::Starter, false);

    let privs = tidb_privilege::PrivilegeRegistry::default();
    let store = MockStoreDomain::create_with_accounts(Some(privs.clone())).unwrap();
    let mut tk = store.new_session().unwrap();
    let rows = |session: &mut Session, sql: &str| row_text(session.run(sql));
    let run = |session: &mut Session, sql: &str| {
        session
            .run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    };
    let contains_err = |session: &mut Session, sql: &str, want: &str| {
        let message = session
            .run(sql)
            .expect_err(sql)
            .to_mysql_error()
            .message;
        assert!(message.contains(want), "{sql}: {message}");
    };
    let need_prefix = "User name must start with `SYSTEM.`";

    run(&mut tk, "create user if not exists `SYSTEM.r1`@`%`");
    run(&mut tk, "create user if not exists `SYSTEM.u1`@`%`");

    contains_err(&mut tk, "create user u2@'%' identified by 'pwd'", need_prefix);
    contains_err(&mut tk, "create role r2", need_prefix);
    run(&mut tk, "create role `SYSTEM.r2`");
    assert_eq!(
        rows(&mut tk, "select User from mysql.user where User='SYSTEM.r2' and Host='%'"),
        [["SYSTEM.r2"]]
    );
    contains_err(&mut tk, "rename user `SYSTEM.u1`@`%` to u2@'%'", need_prefix);

    run(&mut tk, "grant r1 to u1");
    assert_eq!(
        rows(
            &mut tk,
            "select TO_USER from mysql.role_edges where FROM_USER='SYSTEM.r1' and TO_USER='SYSTEM.u1' and TO_HOST='%'"
        ),
        [["SYSTEM.u1"]]
    );

    run(&mut tk, "set default role r1 to u1");
    assert_eq!(
        rows(
            &mut tk,
            "select USER, DEFAULT_ROLE_USER from mysql.default_roles where USER='SYSTEM.u1' and DEFAULT_ROLE_USER='SYSTEM.r1'"
        ),
        [["SYSTEM.u1", "SYSTEM.r1"]]
    );

    run(&mut tk, "set default role none to u1");
    assert!(rows(&mut tk, "select USER from mysql.default_roles where USER='SYSTEM.u1'").is_empty());

    run(&mut tk, "set default role all to u1");
    assert_eq!(
        rows(
            &mut tk,
            "select USER, DEFAULT_ROLE_USER from mysql.default_roles where USER='SYSTEM.u1' and DEFAULT_ROLE_USER='SYSTEM.r1'"
        ),
        [["SYSTEM.u1", "SYSTEM.r1"]]
    );

    run(&mut tk, "revoke r1 from u1");
    assert!(rows(
        &mut tk,
        "select TO_USER from mysql.role_edges where FROM_USER='SYSTEM.r1' and TO_USER='SYSTEM.u1' and TO_HOST='%'"
    )
    .is_empty());
    assert!(rows(&mut tk, "select USER from mysql.default_roles where USER='SYSTEM.u1'").is_empty());

    run(&mut tk, "alter user u1 identified by 'pwd2'");
    assert_eq!(
        rows(&mut tk, "select authentication_string from mysql.user where user='SYSTEM.u1' and host='%'"),
        [[tidb_privilege::encode_password("pwd2")]]
    );

    run(&mut tk, "create user if not exists `SYSTEM.keao.yang`@`%`");
    run(&mut tk, "alter user `keao.yang`@`%` identified by 'pwd3'");
    assert_eq!(
        rows(
            &mut tk,
            "select authentication_string from mysql.user where user='SYSTEM.keao.yang' and host='%'"
        ),
        [[tidb_privilege::encode_password("pwd3")]]
    );

    run(&mut tk, "create user if not exists `SYSTEM.admin`@`%`");
    run(&mut tk, "grant create user on *.* to `SYSTEM.admin`@`%`");
    run(&mut tk, "create user if not exists `SYSTEM.u_sys`@`%`");
    run(&mut tk, "grant system_user on *.* to `SYSTEM.u_sys`@`%`");
    let mut admin_tk = store.new_session().unwrap();
    admin_tk.set_user(tidb_parser::auth::UserIdentity::authenticated("SYSTEM.admin", "%", "SYSTEM.admin", "%"));
    admin_tk.attach_privileges(privs.clone());
    contains_err(&mut admin_tk, "alter user u_sys identified by 'pwd4'", "SYSTEM_USER or SUPER");
    assert_eq!(
        rows(&mut tk, "select authentication_string from mysql.user where user='SYSTEM.u_sys' and host='%'"),
        [[tidb_privilege::encode_password("")]]
    );

    run(&mut tk, "set sql_mode=''");
    contains_err(&mut tk, "grant select on *.* to u_auto@'%'", need_prefix);
    assert!(rows(&mut tk, "select User from mysql.user where User='u_auto' and Host='%'").is_empty());
    run(&mut tk, "set sql_mode=default");

}

/// A session bound to keyspace `ks_b` on a node whose configured keyspace is
/// `ks_a` (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.1)
/// validates new account names against `ks_b`'s prefix, with Go's Starter
/// `ErrUserNameNeedPrefix`, and resolves unprefixed targets to `ks_b.`
/// accounts.
#[test]
fn account_statements_use_the_session_keyspace_prefix() {
    if !tidb_config_kerneltype::is_next_gen() {
        // The starter deploy mode exists only in the nextgen kernel.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::Mode::Starter, false);
    let store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();

    let mut tk = store.new_session().unwrap();
    assert_eq!(tk.keyspace_context().name(), "ks_b");
    // Go `exeerrors.ErrUserNameNeedPrefix`: `mysql.ErrUsername` (1468).
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).expect_err(sql).to_mysql_error();
        assert_eq!(error.code, 1468, "{sql}: {}", error.message);
        error.message
    };
    let run = |session: &mut Session, sql: &str| {
        session
            .run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    };

    assert_eq!(
        error(&mut tk, "create user `ks_a.x`@`%`"),
        "User name must start with `ks_b.` (use `ks_b.ks_a.x` instead)"
    );
    assert_eq!(
        error(&mut tk, "create user x@`%`"),
        "User name must start with `ks_b.` (use `ks_b.x` instead)"
    );
    run(&mut tk, "create user `ks_b.x`@`%`");
    assert_eq!(
        row_text(tk.run("select User from mysql.user where User like 'ks_%'")),
        [["ks_b.x"]]
    );
    assert_eq!(
        error(&mut tk, "rename user `ks_b.x`@`%` to `ks_a.y`@`%`"),
        "User name must start with `ks_b.` (use `ks_b.ks_a.y` instead)"
    );
    // An unprefixed target resolves to the session keyspace's account.
    run(&mut tk, "alter user x@`%` identified by 'pwd'");
    assert_eq!(
        row_text(tk.run("select authentication_string from mysql.user where User='ks_b.x'")),
        [[tidb_privilege::encode_password("pwd")]]
    );

}

/// A session bound to keyspace `ks_b` on a node whose configured
/// keyspace is `ks_a` (multi-keyspace design §6.1) reports `ks_b` in its
/// slow log and statement summary, and its requests' resource-group tags
/// carry `ks_b`.
#[test]
fn observation_and_resource_tags_name_the_session_keyspace() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Named mock keyspaces exist only in the nextgen kernel.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let mut session = store.new_session().unwrap();

    assert_eq!(session.observed_keyspace_name(), "ks_b");
    let keyspace_id = session.keyspace_context().id().expect("a named store's keyspace ID");
    assert_eq!(session.observed_keyspace_id(), keyspace_id);

    session.context_with_initialized_exec_details("select 1");
    let tagger = session
        .statement_kv_context_cell()
        .get()
        .resource_group_tagger
        .expect("the statement's tagger");
    let tag = tidb_proto::ResourceGroupTag::decode(tagger.tag_builder().encode_tag_with_key(&[]).as_slice()).unwrap();
    assert_eq!(tag.keyspace_name.as_deref(), Some(&b"ks_b"[..]));

}

/// The refusal a statement answered with (code and message), or `None`
/// for a statement that ran.
fn refusal(session: &mut Session, sql: &str) -> Option<(u16, String)> {
    session.run(sql).err().map(|error| {
        let error = error.to_mysql_error();
        (error.code, error.message)
    })
}

/// How many DDL jobs wait in the queue. The TiFlash replica poller's own are
/// left out: it adds one whenever it finds a replica available, on its clock.
fn queued_jobs(session: &mut Session) -> String {
    let poller = tidb_model::ActionType::ACTION_UPDATE_TI_FLASH_REPLICA_STATUS.0;
    row_text(session.run(&format!("select count(*) from mysql.tidb_ddl_job where type != {poller}")))[0][0].clone()
}

/// Two tenants dump a plan at once: each archive goes to the storage under
/// its own keyspace's name, records its own keyspace's status and leaves
/// the server's configuration out (design §6.10).
#[test]
fn two_keyspaces_keep_their_own_plan_replayer_files() {
    use tidb_session::domain::mock_store::MockTenant;
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let tenants = ["ks_a", "ks_b"].map(|keyspace| (keyspace, MockTenant::open(keyspace, &system, None).unwrap()));
    tidb_keyspace::set_multi_keyspace_mode(true);
    let tokens = std::thread::scope(|scope| {
        let dumps = tenants.each_ref().map(|(keyspace, tenant)| {
            scope.spawn(move || {
                let mut session = tenant.new_session().unwrap();
                session.run("use test").unwrap();
                session.run(&format!("create table of_{keyspace} (a int)")).unwrap();
                let dumped = row_text(session.run(&format!("plan replayer dump explain select a from of_{keyspace}")));
                let token = dumped[0][1].clone();
                assert_eq!(row_text(session.run("select @@tidb_last_plan_replayer_token")), [[token.clone()]]);
                assert_eq!(row_text(session.run("select token from mysql.plan_replayer_status")), [[token.clone()]]);
                token
            })
        });
        dumps.map(|dump| dump.join().unwrap())
    });
    let context = tidb_gocontext::Context::background();
    for ((keyspace, _), token) in tenants.iter().zip(&tokens) {
        let path = format!("replayer/{token}");
        let storage = tidb_planner_extstore::keyspaces::storage_for_download(&path).unwrap();
        assert!(storage.uri().trim_end_matches('/').ends_with(keyspace), "{}", storage.uri());
        let archive = storage.read_file(&context, &path).unwrap();
        let files = tidb_replayer::zip::read_zip(&archive).unwrap();
        let file = |name: &str| files.iter().find(|(file, _)| file == name).map(|(_, content)| content);
        assert!(file(&format!("schema/test.of_{keyspace}.schema.txt")).is_some(), "{keyspace}'s schema");
        assert!(file("config.toml").unwrap().starts_with(b"# Withheld"), "the server's configuration");
        storage.delete_file(&context, &path).unwrap();
    }

    // Start the background workers outside any session. Give both tenants
    // the same expired capture and start only the first cleaner initially.
    struct RestoreLease(i64);
    impl Drop for RestoreLease {
        fn drop(&mut self) {
            tidb_vardef::set_plan_replayer_gc_lease(self.0);
        }
    }
    let _lease = RestoreLease(tidb_vardef::get_plan_replayer_gc_lease());
    tidb_vardef::set_plan_replayer_gc_lease(200_000_000);
    let expired = "replayer/capture_normal_replayer_expired_1.zip";
    let storage = tenants.each_ref().map(|(_, tenant)| {
        let _scope = tidb_vardef::snapshot::enter(tenant.scope());
        let storage = tidb_planner_extstore::get_global_ext_storage().unwrap();
        storage.write_file(&context, expired, b"expired").unwrap();
        storage
    });
    for (i, (keyspace, tenant)) in tenants.iter().enumerate() {
        let domain = tenant.factory();
        domain.setup_plan_replayer_handle();
        domain.start_plan_replayer_handle();
        domain.setup_dump_file_gc_checker();
        domain.dump_file_gc_checker_loop();
        eventually("expired capture remains", || !storage[i].file_exists(&context, expired).unwrap());
        if i == 0 {
            assert!(storage[1].file_exists(&context, expired).unwrap());
        }

        let mut session = tenant.new_session().unwrap();
        session.run("use test").unwrap();
        let sql = format!("select a from of_{keyspace} where a = 1");
        let (_, digest) = tidb_parser::normalize_digest(&sql);
        let digest = digest.as_str();
        session.run(&format!("plan replayer capture '{digest}' '*'")).unwrap();
        session.run("set @@tidb_enable_plan_replayer_capture = on").unwrap();
        let tasks = domain.get_plan_replayer_handle().unwrap().get_tasks();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].sql_digest, digest);
        assert_eq!(tasks[0].plan_digest, "*");
        assert!(row_text(session.run(&sql)).is_empty());
        let status = format!("select token from mysql.plan_replayer_status where sql_digest = '{digest}'");
        let mut rows = Vec::new();
        eventually("background capture missing", || {
            rows = row_text(session.run(&status));
            !rows.is_empty()
        });
        assert_eq!(rows.len(), 1);
        let token = &rows[0][0];
        assert!(token.starts_with("capture_normal_replayer_"), "{token}");
        let path = format!("replayer/{token}");
        let archive = storage[i].read_file(&context, &path).unwrap();
        let files = tidb_replayer::zip::read_zip(&archive).unwrap();
        assert!(files.iter().any(|(name, _)| name == &format!("schema/test.of_{keyspace}.schema.txt")));
        assert!(files.iter().any(|(name, data)| name == "config.toml" && data.starts_with(b"# Withheld")));
        assert!(!storage[1 - i].file_exists(&context, &path).unwrap());
        storage[i].delete_file(&context, &path).unwrap();
    }
    drop(tenants);
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// On a multi-keyspace node a session without a keyspace runtime's own
/// BRIE jobs never reaches the process's (design §6.10), and storage a
/// tenant may not use is refused with `ER_NOT_SUPPORTED_YET` (1235). A
/// single-keyspace node runs the same statements as before.
#[test]
fn a_multi_keyspace_node_refuses_the_process_brie_queue() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only (a classic store names no
        // keyspace for the session to act for).
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    session.run("use test").unwrap();
    session.run("create table t (a int)").unwrap();
    let brie_statements = [
        "backup database * to 'noop://br-multi-keyspace'",
        "restore database * from 'noop://br-multi-keyspace'",
        "show backups",
        "show restores",
        "show br job query 1",
        "cancel br job 1",
    ];
    let refused = [
        "backup database * to 'local:///tmp/br-multi-keyspace'",
        "restore database * from 's3://bucket/br-multi-keyspace'",
    ];
    let brie_queue = &*tidb_executor::brie::GLOBAL_BRIE_QUEUE;
    let brie_accesses = brie_queue.accesses();
    tidb_keyspace::set_multi_keyspace_mode(true);
    for sql in brie_statements {
        assert!(refusal(&mut session, sql).is_some(), "{sql} ran");
    }
    for sql in refused {
        let (code, message) = refusal(&mut session, sql).unwrap_or_else(|| panic!("{sql} ran"));
        assert_eq!(code, 1235, "{sql}: {message}");
        assert!(message.ends_with("on a multi-keyspace node'"), "{sql}: {message}");
    }
    assert_eq!(brie_queue.accesses(), brie_accesses);

    tidb_keyspace::set_multi_keyspace_mode(false);
    for sql in brie_statements.iter().chain(&refused) {
        if let Some((_, message)) = refusal(&mut session, sql) {
            assert!(!message.contains("multi-keyspace"), "{sql}: {message}");
        }
    }
    assert!(brie_queue.accesses() > brie_accesses);
}

/// Two keyspaces of one node with import jobs of the same ID (design §6.10):
/// each lists and cancels its own, and its IMPORT INTO reaches its own import
/// store, whichever keyspace opened last. An import that only this node could
/// run is refused before it makes a job, for DXF runs in SYSTEM alone.
#[test]
fn two_keyspaces_keep_their_own_import_jobs() {
    use std::sync::Arc;
    use tidb_dxf_importinto::counting_store::CountingImportStore;
    use tidb_session::domain::mock_store::MockTenant;
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let stores = [Arc::new(CountingImportStore::default()), Arc::new(CountingImportStore::default())];
    let a = MockTenant::open("ks_a", &system, Some(stores[0].clone())).unwrap();
    let b = MockTenant::open("ks_b", &system, Some(stores[1].clone())).unwrap();
    // The process's own, which no tenant's statement may use.
    tidb_dxf_storage::set_task_manager(None);
    let process_store = Arc::new(CountingImportStore::default());
    tidb_dxf_importinto::set_import_store(Some(process_store.clone()));
    tidb_keyspace::set_multi_keyspace_mode(true);

    let mut sessions = [a.new_session().unwrap(), b.new_session().unwrap()];
    for (session, table) in sessions.iter_mut().zip(["of_a", "of_b"]) {
        session.run("create table test.t (a int)").unwrap();
        session
            .run(&format!(
                "insert into mysql.tidb_import_jobs \
                 (id, table_schema, table_name, table_id, created_by, parameters, source_file_size, status, step) \
                 values (1, 'test', '{table}', 1, 'root@%', '{{}}', 0, 'pending', '')"
            ))
            .unwrap();
    }
    let jobs = |session: &mut Session| -> Vec<(String, String)> {
        row_text(session.run("show import jobs")).into_iter().map(|row| (row[3].clone(), row[6].clone())).collect()
    };
    let [of_a, of_b] = &mut sessions;
    assert_eq!(jobs(of_a), [("`test`.`of_a`".to_owned(), "pending".to_owned())]);
    assert_eq!(jobs(of_b), [("`test`.`of_b`".to_owned(), "pending".to_owned())]);
    of_a.run("cancel import job 1").unwrap();
    assert_eq!(jobs(of_a), [("`test`.`of_a`".to_owned(), "cancelled".to_owned())]);
    assert_eq!(jobs(of_b), [("`test`.`of_b`".to_owned(), "pending".to_owned())]);

    for (session, own, other) in [(of_a, 0, 1), (of_b, 1, 0)] {
        let before = (stores[own].calls(), stores[other].calls());
        let (_, message) = refusal(session, "import into test.t from 'noop:///data.csv'").unwrap();
        assert!(!message.contains("multi-keyspace"), "{message}");
        assert!(stores[own].calls() > before.0, "{message}");
        assert_eq!(stores[other].calls(), before.1);
        for source in ["/tmp/data.csv", "s3://bucket/data.csv"] {
            let (code, message) = refusal(session, &format!("import into test.t from '{source}'")).unwrap();
            assert_eq!(code, 1235, "{message}");
        }
        assert_eq!(jobs(session).len(), 1, "the refused import made a job");
    }
    assert_eq!(process_store.calls(), 0);
    tidb_keyspace::set_multi_keyspace_mode(false);
    tidb_dxf_importinto::set_import_store(None);
}

/// Two keyspaces of one node fill `AUTO_ID_CACHE=1` tables of the same ID at
/// once (design §6.9): each keyspace's IDs count from 1 without a gap or a
/// duplicate, and a rebase in one does not move the other.
#[test]
fn two_keyspaces_allocate_auto_id_cache_1_ids_at_once() {
    const SESSIONS: usize = 3;
    const INSERTS: usize = 40;
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let stores = ["ks_a", "ks_b"].map(|keyspace| MockStoreDomain::create_for_keyspace(keyspace).unwrap());
    tidb_keyspace::set_multi_keyspace_mode(true);
    let mut table_ids = Vec::new();
    for store in &stores {
        let mut session = store.new_session().unwrap();
        session.run("create table test.t (id int primary key auto_increment, v int) auto_id_cache = 1").unwrap();
        table_ids.push(row_text(session.run(
            "select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'",
        )));
    }
    assert_eq!(table_ids[0], table_ids[1], "the test needs colliding table IDs");

    std::thread::scope(|threads| {
        for store in &stores {
            for _ in 0..SESSIONS {
                threads.spawn(move || {
                    let mut session = store.new_session().unwrap();
                    for _ in 0..INSERTS {
                        session.run("insert into test.t (v) values (1)").unwrap();
                    }
                });
            }
        }
    });
    let total = (SESSIONS * INSERTS).to_string();
    let mut sessions = stores.each_ref().map(|store| store.new_session().unwrap());
    for session in &mut sessions {
        let ids = row_text(session.run("select count(*), min(id), max(id) from test.t"));
        assert_eq!(ids, [[total.as_str(), "1", total.as_str()]]);
    }
    sessions[0].run("alter table test.t auto_increment = 5000").unwrap();
    for (session, next) in sessions.iter_mut().zip(["5000".to_owned(), (SESSIONS * INSERTS + 1).to_string()]) {
        session.run("insert into test.t (v) values (2)").unwrap();
        assert_eq!(row_text(session.run("select id from test.t where v = 2")), [[next]]);
    }
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// A keyspace's TiFlash replica manager over the PD both keyspaces reach: it
/// keeps each rule there as the real manager writes it
/// (`tiflash_keyspace::encode_rule`), and answers the rest from its own mock
/// TiFlash.
struct SharedPdTiFlash {
    codec: tikv_client::request::ApiV2Codec,
    pd: std::sync::Arc<tidb_goruntime::sync::Mutex<std::collections::BTreeMap<String, tikv_client::pd_http::Rule>>>,
    own: tidb_domain_infosync::tiflash_manager::MockTiFlashReplicaManagerCtx,
}

impl tidb_domain_infosync::tiflash_manager::TiFlashReplicaManager for SharedPdTiFlash {
    fn set_tiflash_group_config(&self) -> Result<(), String> {
        self.own.set_tiflash_group_config()
    }
    fn set_placement_rule(&self, rule: &tikv_client::pd_http::Rule) -> Result<(), String> {
        let encoded = tidb_domain_infosync::tiflash_keyspace::encode_rule(Some(&self.codec), rule);
        if encoded.count == 0 {
            self.pd.lock().unwrap().remove(&encoded.id);
        } else {
            self.pd.lock().unwrap().insert(encoded.id.clone(), encoded);
        }
        self.own.set_placement_rule(rule)
    }
    fn set_placement_rule_batch(&self, rules: &[tikv_client::pd_http::Rule]) -> Result<(), String> {
        rules.iter().try_for_each(|rule| self.set_placement_rule(rule))
    }
    fn get_placement_rule(&self, table_id: i64) -> Result<tikv_client::pd_http::Rule, String> {
        let id = tidb_domain_infosync::tiflash_keyspace::rule_id(Some(&self.codec), table_id);
        Ok(self.pd.lock().unwrap().get(&id).cloned().unwrap_or_default())
    }
    fn post_accelerate_schedule_batch(&self, table_ids: &[i64]) -> Result<(), String> {
        self.own.post_accelerate_schedule_batch(table_ids)
    }
    fn update_tiflash_progress_cache(&self, table_id: i64, progress: f64) {
        self.own.update_tiflash_progress_cache(table_id, progress);
    }
    fn get_tiflash_progress_from_cache(&self, table_id: i64) -> Option<f64> {
        self.own.get_tiflash_progress_from_cache(table_id)
    }
    fn delete_tiflash_progress_from_cache(&self, table_id: i64) {
        self.own.delete_tiflash_progress_from_cache(table_id);
    }
    fn clean_tiflash_progress_cache(&self) {
        self.own.clean_tiflash_progress_cache();
    }
    fn get_stores_stat(&self) -> Result<tikv_client::pd_http::StoresInfo, String> {
        self.own.get_stores_stat()
    }
    fn sync_tiflash_table_schema(&self, table_id: i64, stores: &[tikv_client::pd_http::StoreInfo]) -> Result<(), String> {
        self.own.sync_tiflash_table_schema(table_id, stores)
    }
    fn get_region_count_from_pd(&self, table_id: i64) -> Result<i64, String> {
        self.own.get_region_count_from_pd(table_id)
    }
}

/// Go `ddl.PollTiFlashInterval` until dropped.
struct PollInterval(std::time::Duration);

impl PollInterval {
    fn set(interval: std::time::Duration) -> Self {
        let previous = tidb_ddl::tiflash_replica_manager::poll_tiflash_interval();
        tidb_ddl::tiflash_replica_manager::set_poll_tiflash_interval(interval);
        Self(previous)
    }
}

impl Drop for PollInterval {
    fn drop(&mut self) {
        tidb_ddl::tiflash_replica_manager::set_poll_tiflash_interval(self.0);
    }
}

/// TiFlash replicas of two keyspaces on one node (design §6.2), at the same
/// time and with the same table IDs. Each keyspace's rules carry its
/// keyspace in PD, its own poller makes its tables available, and a
/// partition change, TRUNCATE or `SET TIFLASH REPLICA 0` in one leaves the
/// other's rules, availability and progress.
#[test]
fn two_keyspaces_keep_their_own_tiflash_replicas() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let _interval = PollInterval::set(std::time::Duration::from_millis(50));
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let pd = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(std::collections::BTreeMap::new()));
    let open = |keyspace| {
        use tidb_domain_infosync::tiflash_manager::{MockTiFlash, MockTiFlashReplicaManagerCtx, TiFlashReplicaManager as _};
        let store = tidb_session::domain::mock_store::MockTenant::open_with_mock_tiflash(keyspace, &system, None, 2).unwrap();
        let own = MockTiFlashReplicaManagerCtx::default();
        own.set_mock_tiflash(std::sync::Arc::new(MockTiFlash::new()));
        let manager = SharedPdTiFlash { codec: keyspace_codec(&store), pd: pd.clone(), own };
        store.info_syncer().init_tiflash_replica_manager(Some(std::sync::Arc::new(manager)));
        store
    };
    let tenants = [("a", 1, open("ks_a")), ("b", 2, open("ks_b"))];
    let rules = |store: &MockStoreDomain| -> std::collections::BTreeMap<String, i64> {
        let codec = keyspace_codec(store);
        let prefix = format!("keyspace-{}-", codec.keyspace_id());
        let (first, last) = codec.encode_range(&[], &[0xff]);
        let own: Vec<_> = pd.lock().unwrap().values().filter(|rule| rule.id.starts_with(&prefix)).cloned().collect();
        own.into_iter()
            .map(|rule| {
                assert!(first <= rule.start_key && rule.start_key < rule.end_key && rule.end_key <= last, "{rule:?}");
                (rule.id[prefix.len()..].to_owned(), rule.count)
            })
            .collect()
    };
    let rule = |session: &mut Session, table: &str, partition: Option<&str>| {
        format!("table-{}-r", physical_id(session, table, partition))
    };
    let replica = |session: &mut Session, table: &str| {
        row_text(session.run(&format!(
            "select replica_count, available, progress from information_schema.tiflash_replica where table_name = '{table}'"
        )))
    };
    let node = SharedNode::start();
    std::thread::scope(|scope| {
        for (tag, count, store) in &tenants {
            scope.spawn(move || {
                let mut session = store.new_session().unwrap();
                for sql in [
                    "use test".to_owned(),
                    "create table t (a int)".to_owned(),
                    "create table ft (a int) partition by range (a) (partition p0 values less than (10))".to_owned(),
                    format!("alter table t set tiflash replica {count}"),
                    format!("alter table ft set tiflash replica {count}"),
                ] {
                    session.run(&sql).unwrap_or_else(|error| panic!("{tag}: {sql}: {error:?}"));
                }
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
                for table in ["t", "ft"] {
                    while replica(&mut session, table)[0][1] != "1" {
                        assert!(std::time::Instant::now() < deadline, "{tag}'s {table} is not available: {:?}", replica(&mut session, table));
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    assert_eq!(replica(&mut session, table)[0][0], count.to_string(), "{tag}");
                }
            });
        }
    });
    let [(_, _, a_store), (_, _, b_store)] = &tenants;
    let (mut a, mut b) = (a_store.new_session().unwrap(), b_store.new_session().unwrap());
    let names = |session: &mut Session| [rule(session, "t", None), rule(session, "ft", Some("p0"))];
    let (a_names, b_names) = (names(&mut a), names(&mut b));
    assert_eq!(a_names, b_names, "the keyspaces' table IDs do not collide");
    let b_rules: std::collections::BTreeMap<_, _> = b_names.iter().map(|name| (name.clone(), 2)).collect();
    assert_eq!(rules(b_store), b_rules);
    assert_eq!(rules(a_store), a_names.iter().map(|name| (name.clone(), 1)).collect());

    // One keyspace's changes: a new partition, a TRUNCATE, no replica.
    for sql in ["use test", "alter table ft add partition (partition p1 values less than (20))", "truncate table t"] {
        a.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let own = rules(a_store);
    for name in [rule(&mut a, "ft", Some("p1")), rule(&mut a, "t", None)] {
        assert_eq!(own.get(&name), Some(&1), "{name}: {own:?}");
    }
    assert_eq!(rules(b_store), b_rules, "ks_a's DDL changed ks_b's rules");
    let table = rule(&mut a, "t", None);
    a.run("alter table t set tiflash replica 0").unwrap();
    assert!(!rules(a_store).contains_key(&table));
    assert!(replica(&mut a, "t").is_empty());
    assert_eq!(rules(b_store), b_rules);
    assert_eq!(replica(&mut b, "t")[0][..2], ["2", "1"]);
    drop(node);
}

/// A tenant of a multi-keyspace node sets its keyspace's GLOBAL variables
/// but not the process's (design §6.3): a variable whose value is the
/// process's memory, log, PD client or watchdog, or one Go scopes to the
/// instance, answers `ER_SPECIFIC_ACCESS_DENIED_ERROR` (1227) for `SET
/// GLOBAL` and `SET INSTANCE`. A single-keyspace node sets them as before.
#[test]
fn a_tenant_cannot_set_process_variables() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    let process_variables = [
        "set global tidb_plan_replayer_file_retention_time = '24h'",
        "set global tidb_enable_instance_plan_cache = on",
        "set global tidb_schema_cache_size = 1073741824",
        "set global tidb_memory_usage_alarm_ratio = 0.5",
        "set global tidb_general_log = 1",
        "set instance tidb_general_log = 1",
        "set tidb_general_log = 1",
        "set global tidb_expensive_query_time_threshold = 120",
        // Hooks writing another crate's process state.
        "set global tidb_mem_quota_analyze = 1073741824",
        "set global tidb_top_sql_max_time_series_count = 77",
        "set global tidb_enable_resource_control = off",
    ];

    tidb_keyspace::set_multi_keyspace_mode(true);
    let resource_control_client = tikv_client::resource_control_enabled();
    // A single node cannot disable its only DDL owner (8246). Check the
    // tenant refusal here and keep both owners enabled in the control.
    for sql in process_variables.into_iter().chain([
        "set instance tidb_enable_ddl = off",
        "set instance tidb_enable_stats_owner = off",
    ]) {
        let (code, message) = refusal(&mut session, sql).unwrap_or_else(|| panic!("{sql} ran"));
        assert_eq!(code, 1227, "{sql}: {message}");
        assert!(message.contains("RESTRICTED_VARIABLES_ADMIN"), "{sql}: {message}");
    }
    // PD keeps one external timestamp per cluster, not per keyspace: a
    // tenant cannot move it for every keyspace.
    let (code, message) =
        refusal(&mut session, "set global tidb_external_ts = 1000").expect("set global tidb_external_ts ran");
    assert_eq!(code, 1227, "{message}");
    // The refused SET reached no process switch.
    assert_eq!(tikv_client::resource_control_enabled(), resource_control_client);
    // The keyspace's own variables, and the session's.
    for sql in ["set global tidb_enable_foreign_key = off", "set global tidb_enable_foreign_key = on", "set tidb_mem_quota_query = 1073741824"] {
        assert_eq!(refusal(&mut session, sql), None, "{sql}");
    }

    tidb_keyspace::set_multi_keyspace_mode(false);
    for sql in process_variables {
        assert_eq!(refusal(&mut session, sql), None, "{sql}");
    }
    for sql in [
        "set global tidb_plan_replayer_file_retention_time = default",
        "set instance tidb_enable_ddl = on",
        "set instance tidb_enable_stats_owner = on",
        "set global tidb_enable_instance_plan_cache = default",
        "set global tidb_schema_cache_size = default",
        "set global tidb_memory_usage_alarm_ratio = default",
        "set global tidb_general_log = 0",
        "set global tidb_expensive_query_time_threshold = default",
        "set global tidb_mem_quota_analyze = default",
        "set global tidb_top_sql_max_time_series_count = default",
        "set global tidb_enable_resource_control = on",
    ] {
        assert_eq!(refusal(&mut session, sql), None, "{sql}");
    }
}

/// A PD affinity client that counts its calls and holds its groups in
/// memory (upstream checks that PD answers a created group's state).
#[derive(Default)]
struct CountingAffinity(std::sync::atomic::AtomicUsize, tidb_domain_affinity::MockManager);

impl CountingAffinity {
    fn calls(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn count(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl tidb_domain_affinity::PdAffinityClient for CountingAffinity {
    fn get_region_label_rules_by_ids(
        &self,
        _ids: &[String],
    ) -> Result<Vec<tidb_domain_affinity::LabelRule>, tidb_domain_affinity::PdHttpError> {
        self.count();
        Ok(Vec::new())
    }

    fn create_affinity_groups(
        &self,
        groups: &tidb_domain_affinity::AffinityGroups,
        _skip_exist_check: bool,
        inherit_policy_from: &std::collections::BTreeMap<String, String>,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.count();
        self.1.create_replacement_affinity_groups_if_not_exists(groups, inherit_policy_from)?;
        self.1.get_affinity_groups(&groups.keys().cloned().collect::<Vec<_>>())
    }
    fn get_affinity_groups(
        &self,
        ids: &[String],
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.count();
        self.1.get_affinity_groups(ids)
    }
    fn get_affinity_groups_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.count();
        self.1.get_affinity_groups_by_prefix(prefix)
    }
    fn update_affinity_group_policies(
        &self,
        ids: &[String],
        policy: &str,
    ) -> Result<tidb_domain_affinity::AffinityGroupStates, tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.count();
        self.1.update_affinity_group_policies(ids, policy)?;
        self.1.get_affinity_groups(ids)
    }
    fn batch_delete_affinity_groups(&self, ids: &[String], _force: bool) -> Result<(), tidb_domain_affinity::PdHttpError> {
        use tidb_domain_affinity::Manager as _;
        self.count();
        self.1.delete_affinity_groups(ids)
    }
}

/// The table's (or partition's) physical ID in `test`.
fn physical_id(session: &mut Session, table: &str, partition: Option<&str>) -> i64 {
    let sql = match partition {
        None => format!("select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = '{table}'"),
        Some(partition) => format!(
            "select tidb_partition_id from information_schema.partitions where table_schema = 'test' and table_name = '{table}' and partition_name = '{partition}'"
        ),
    };
    row_text(session.run(&sql))[0][0].parse().unwrap()
}

/// Runs `arm` once, before the first step of a job of `action` whose saved
/// state `ready` accepts: the job was persisted by a single-keyspace node,
/// and the step that resumes it runs on a multi-keyspace node.
fn before_resumed_step(
    action: tidb_model::ActionType,
    ready: impl Fn(&tidb_model::Job) -> bool + Send + Sync + 'static,
    arm: impl Fn(&mut tidb_model::Job) + Send + Sync + 'static,
) -> tidb_failpoint::Guard {
    let armed = std::sync::atomic::AtomicBool::new(false);
    tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
        let Some(job) = job.downcast_mut::<tidb_model::Job>() else {
            return;
        };
        if job.type_ == action && ready(job) && !armed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            arm(job);
            tidb_keyspace::set_multi_keyspace_mode(true);
        }
    })
}

/// A materialized view's out-of-place cutover job, DONE and persisted, is
/// finished by a separate step that cleans up after the old MV ID (Go
/// `transitOneJobStep`'s done branch). On a multi-keyspace node, as on a
/// single-keyspace one, that cleanup deletes the tenant's own refresh alert
/// and TiFlash progress entry; another keyspace's entry for the same table
/// ID stays (design §6.2).
#[test]
fn a_cutover_cleans_up_its_own_keyspaces_tiflash_progress_only() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    // Go master's materialized-view system tables, which the mock store's
    // bootstrap does not create.
    for table in tidb_metadef::BOOTSTRAP_TABLES.iter().filter(|table| {
        matches!(
            table.name,
            "tidb_mview_refresh_info" | "tidb_mlog_purge_info" | "tidb_mview_refresh_hist" | "tidb_mview_refresh_alert" | "tidb_mlog_purge_hist"
        )
    }) {
        session.run(table.create_sql).unwrap_or_else(|error| panic!("{}: {error:?}", table.name));
    }
    session.run(tidb_metadef::system_tables_def::CREATE_TI_DBMVIEW_FAST_REFRESH_SOURCE_INFO_TABLE).unwrap();
    for sql in [
        "set tidb_mview_enable = on",
        "use test",
        "create table t (a int not null, b int not null)",
        "insert into t values (1, 10), (2, 7)",
        "create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)",
        "create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let affinity = std::sync::Arc::new(CountingAffinity::default());
    tidb_domain_affinity::init_manager(Some(affinity.clone()));
    let alert = |id: i64| {
        format!(
            "insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values ({id}, 'test', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())"
        )
    };
    let alerts = |session: &mut Session, id: i64| {
        row_text(session.run(&format!("select count(*) from mysql.tidb_mview_refresh_alert where MVIEW_ID = {id}")))
    };
    let cache = |id| tidb_domain_infosync::info_syncer::get_tiflash_progress_from_cache(id);

    // Single-keyspace: the cutover deletes the alert and the progress entry.
    // The old affinity group is not deleted here: since Go 6cc48a0c639 it
    // waits for delete-range GC.
    let old = physical_id(&mut session, "mv", None);
    session.run(&alert(old)).unwrap();
    tidb_domain_infosync::info_syncer::update_tiflash_progress_cache(old, 0.5);
    session.run("refresh materialized view mv complete out of place").unwrap();
    assert_ne!(physical_id(&mut session, "mv", None), old);
    assert_eq!(alerts(&mut session, old), [["0"]]);
    assert_eq!(cache(old), None);
    let affinity_calls = affinity.calls();

    // Multi-keyspace: another keyspace's progress entry for the same ID survives.
    let other = tidb_domain_infosync::info_syncer::InfoSyncer::new(7);
    tidb_keyspace::set_multi_keyspace_mode(true);
    let old = physical_id(&mut session, "mv", None);
    session.run(&alert(old)).unwrap();
    tidb_domain_infosync::info_syncer::update_tiflash_progress_cache(old, 0.5);
    other.tiflash_replica_manager().update_tiflash_progress_cache(old, 0.25);
    assert_eq!(refusal(&mut session, "refresh materialized view mv complete out of place"), None);
    assert_ne!(physical_id(&mut session, "mv", None), old);
    assert_eq!(
        row_text(session.run(
            "select state from information_schema.ddl_jobs where job_type = 'refresh materialized view complete out-of-place cutover' order by job_id desc limit 1"
        )),
        [["synced"]]
    );
    assert_eq!(alerts(&mut session, old), [["0"]], "the tenant's own alert is cleaned up");
    assert_eq!(cache(old), None, "the tenant's own progress entry is cleaned up");
    assert_eq!(
        other.tiflash_replica_manager().get_tiflash_progress_from_cache(old),
        Some(0.25),
        "another keyspace's progress entry survives"
    );
    // As on a single-keyspace node, the old group waits for delete-range GC.
    assert_eq!(affinity.calls(), affinity_calls);

    tidb_keyspace::set_multi_keyspace_mode(false);
    tidb_domain_affinity::init_manager(None);
}

/// Affinity groups of two keyspaces on one node (design §6.2), under the
/// same table IDs: PD keeps each as `_tidb_ks<keyspace ID>_...`, SHOW
/// AFFINITY lists the session keyspace's, and one keyspace's TRUNCATE or
/// `AFFINITY = ''` leaves the other's groups.
#[test]
fn two_keyspaces_keep_their_own_affinity_groups() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    let stores = [open("ks_a"), open("ks_b")];
    // The PD both keyspaces reach.
    let pd = std::sync::Arc::new(CountingAffinity::default());
    for store in &stores {
        store.info_syncer().init_affinity_manager(Some(pd.clone()));
    }
    let groups = |store: &MockStoreDomain| -> Vec<String> {
        use tidb_domain_affinity::Manager as _;
        let prefix = format!("_tidb_ks{}_", keyspace_codec(store).keyspace_id());
        let mut ids = pd.1.get_affinity_groups_by_prefix(&prefix)
            .unwrap()
            .into_keys()
            .map(|id| id[prefix.len()..].to_owned())
            .collect::<Vec<_>>();
        ids.sort();
        ids
    };
    let node = SharedNode::start();
    std::thread::scope(|scope| {
        for store in &stores {
            scope.spawn(move || {
                let mut session = store.new_session().unwrap();
                for sql in [
                    "use test",
                    "create table t (a int) affinity = 'table'",
                    "create table p (a int) affinity = 'partition' partition by hash (a) partitions 2",
                ] {
                    session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
                }
            });
        }
    });
    let [mut a, mut b] = [0, 1].map(|index: usize| stores[index].new_session().unwrap());
    let shown = |session: &mut Session| {
        row_text(session.run("show affinity")).into_iter().map(|row| format!("{}.{}", row[0], row[1])).collect::<Vec<_>>()
    };
    assert_eq!(physical_id(&mut a, "t", None), physical_id(&mut b, "t", None), "the keyspaces' table IDs do not collide");
    let b_groups = groups(&stores[1]);
    assert_eq!(b_groups.len(), 3, "{b_groups:?}");
    assert_eq!(groups(&stores[0]), b_groups, "the same IDs in each keyspace");
    for session in [&mut a, &mut b] {
        assert_eq!(shown(session), ["test.p", "test.p", "test.t"]);
    }

    a.run("use test").unwrap();
    a.run("truncate table t").unwrap();
    let truncated = format!("t_{}", physical_id(&mut a, "t", None));
    assert!(groups(&stores[0]).contains(&truncated) && !b_groups.contains(&truncated));
    a.run("alter table p affinity = ''").unwrap();
    assert!(groups(&stores[0]).iter().all(|id| id.starts_with("t_")), "{:?}", groups(&stores[0]));
    assert_eq!(shown(&mut a), ["test.t"]);
    assert_eq!(groups(&stores[1]), b_groups, "ks_a's DDL changed ks_b's groups");
    assert_eq!(shown(&mut b), ["test.p", "test.p", "test.t"]);
    drop(node);
    tidb_domain_affinity::init_manager(None);
}

/// An ADD PARTITION of a table with an available TiFlash replica, saved in
/// its REPLICA_ONLY state by a single-keyspace node, checks the new
/// partitions' replication in PD and writes their progress into its
/// keyspace's cache. Resumed on a multi-keyspace node the job finishes, and
/// another keyspace's entry for the same partition ID survives (design §6.2).
#[test]
fn a_resumed_add_partition_writes_its_own_keyspaces_tiflash_progress() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create_with_mock_tiflash(1).unwrap();
    let mut session = store.new_session().unwrap();
    for sql in [
        "use test",
        "create table ft (a int) partition by range (a) (partition p0 values less than (10))",
        "alter table ft set tiflash replica 1",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    use tidb_session::domain::cluster_session_node::DomainTestSessions as _;
    store.factory().update_table_replica_info(physical_id(&mut session, "ft", Some("p0")), true).unwrap();
    // The mock's regions have no TiFlash peers: Go's failpoint reports the
    // new partitions replicated.
    let _replicated = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockWaitTiFlashReplicaOK", "return(true)");
    let cache = |id| tidb_domain_infosync::info_syncer::get_tiflash_progress_from_cache(id);

    // Single-keyspace: the new partition's progress is cached.
    session.run("alter table ft add partition (partition p1 values less than (20))").unwrap();
    let p1 = physical_id(&mut session, "ft", Some("p1"));
    assert_eq!(cache(p1), Some(1.0));

    // Saved at REPLICA_ONLY, resumed on a multi-keyspace node.
    let adding = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let other = std::sync::Arc::new(tidb_domain_infosync::info_syncer::InfoSyncer::new(7));
    let (seeded, seeded_in) = (adding.clone(), other.clone());
    let _resume = before_resumed_step(
        tidb_model::ActionType::ACTION_ADD_TABLE_PARTITION,
        |job| job.schema_state == tidb_model::SchemaState::REPLICA_ONLY && job.is_running(),
        move |job| {
            let args = tidb_model::get_table_partition_args(&mut job.clone()).unwrap().unwrap();
            let part_info = args.read().part_info.get().unwrap().read().clone_like_go();
            for definition in part_info.definitions.snapshot() {
                // Another keyspace's table with the same partition ID.
                seeded_in.tiflash_replica_manager().update_tiflash_progress_cache(definition.id, 0.25);
                seeded.lock().unwrap().push(definition.id);
            }
        },
    );
    session.run("alter table ft add partition (partition p2 values less than (30))").unwrap();
    let adding = adding.lock().unwrap().clone();
    assert!(!adding.is_empty(), "the job reached REPLICA_ONLY");
    for id in &adding {
        assert_eq!(cache(*id), Some(1.0), "the tenant's own progress");
        let others = other.tiflash_replica_manager().get_tiflash_progress_from_cache(*id);
        assert_eq!(others, Some(0.25), "another keyspace's progress entry survives");
    }
    assert_eq!(
        row_text(session.run(
            "select state from information_schema.ddl_jobs where job_type = 'add partition' order by job_id desc limit 1"
        )),
        [["synced"]]
    );
    assert_eq!(
        row_text(session.run(
            "select group_concat(partition_name order by partition_ordinal_position) from information_schema.partitions where table_schema = 'test' and table_name = 'ft'"
        )),
        [["p0,p1,p2"]]
    );
    assert_eq!(queued_jobs(&mut session), "0");

    tidb_keyspace::set_multi_keyspace_mode(false);
    for id in adding.into_iter().chain([p1]) {
        tidb_domain_infosync::info_syncer::delete_tiflash_progress_from_cache(id);
    }
}

/// A columnar index job, saved in WRITE_REORGANIZATION with its snapshot
/// version set by a single-keyspace node, polls the index build's progress
/// in its own keyspace (design §6.2). Resumed on a multi-keyspace node the
/// job finishes and the index is public.
#[test]
fn a_resumed_columnar_index_finishes_on_a_multi_keyspace_node() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create_with_mock_tiflash(2).unwrap();
    tidb_domain_infosync::info_syncer::set_mock_tiflash(std::sync::Arc::new(
        tidb_domain_infosync::tiflash_manager::MockTiFlash::new(),
    ));
    let mut session = store.new_session().unwrap();
    for sql in ["use test", "create table vt (a int, c vector(3))", "alter table vt set tiflash replica 2"] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let _done = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess", "return(1)");
    let _resume = before_resumed_step(
        tidb_model::ActionType::ACTION_ADD_COLUMNAR_INDEX,
        |job| {
            job.schema_state == tidb_model::SchemaState::WRITE_REORGANIZATION
                && job.snapshot_version != 0
                && job.is_running()
        },
        |_| {},
    );
    session.run("alter table vt add vector index vidx((vec_cosine_distance(c))) using hnsw").unwrap();
    assert_eq!(
        row_text(session.run(
            "select state from information_schema.ddl_jobs where job_type = 'add columnar index' order by job_id desc limit 1"
        )),
        [["synced"]]
    );
    assert_eq!(
        row_text(session.run(
            "select count(*) from information_schema.tidb_indexes where table_schema = 'test' and table_name = 'vt' and key_name = 'vidx'"
        )),
        [["1"]]
    );
    assert_eq!(queued_jobs(&mut session), "0");
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// FLASHBACK CLUSTER closes and later restores PD's schedule limits, which
/// are the whole PD cluster's: a multi-keyspace node refuses it.
#[test]
fn a_multi_keyspace_node_refuses_flashback_cluster() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    tidb_keyspace::set_multi_keyspace_mode(true);
    let (code, message) = refusal(&mut session, "flashback cluster to timestamp '2026-01-01 00:00:00'")
        .expect("FLASHBACK CLUSTER ran");
    assert_eq!(code, 1235, "{message}");
    assert!(message.ends_with("FLASHBACK CLUSTER on a multi-keyspace node'"), "{message}");
    assert_eq!(queued_jobs(&mut session), "0");
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// A schedule manager that keeps its configuration and counts its writes.
#[derive(Debug, Default)]
struct CountingSchedule {
    config: tidb_goruntime::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>,
    writes: std::sync::atomic::AtomicUsize,
}

impl tidb_domain_infosync::schedule_manager::ScheduleManager for CountingSchedule {
    fn get_schedule_config(&self) -> Result<std::collections::HashMap<String, serde_json::Value>, String> {
        Ok(self.config.lock().unwrap().clone())
    }

    fn set_schedule_config(&self, config: &std::collections::HashMap<String, serde_json::Value>) -> Result<(), String> {
        self.writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.config.lock().unwrap().extend(config.iter().map(|(key, value)| (key.clone(), value.clone())));
        Ok(())
    }
}

/// A FLASHBACK CLUSTER job saved PD's schedule limits in `DELETE_ONLY` and
/// carries no record of its close (a Go node's job, or this port's before
/// the record). Resumed on a multi-keyspace node, as on any node, it is
/// cancelled in `DELETE_ONLY`, writes nothing to PD, and hands the saved
/// value off to the operator.
#[test]
fn a_resumed_flashback_without_a_pd_schedule_record_is_cancelled_on_a_multi_keyspace_node() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(10));
    session.run("begin").unwrap();
    let ts: u64 = row_text(session.run("select @@tidb_current_ts"))[0][0].parse().unwrap();
    session.run("rollback").unwrap();
    let inject_safe_ts = (((ts >> 18) + 10_000) << 18).to_string();
    let _mock = [
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", "return(true)"),
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/injectSafeTS", &format!("return({inject_safe_ts})")),
    ];
    let safe_point = (chrono::Local::now() - chrono::Duration::hours(48)).format("%Y%m%d-%H:%M:%S%.3f %z").to_string();
    session.run("delete from mysql.tidb where variable_name in ('tikv_gc_safe_point', 'tikv_gc_enable')").unwrap();
    session
        .run(&format!("insert into mysql.tidb values ('tikv_gc_safe_point', '{safe_point}', '')"))
        .unwrap();
    let schedule = std::sync::Arc::new(CountingSchedule::default());
    schedule.config.lock().unwrap().insert("merge-schedule-limit".to_owned(), serde_json::json!(9));
    tidb_domain_infosync::info_syncer::init_schedule_manager(Some(schedule.clone()));
    let states = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let seen = states.clone();
    let _after = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", move |job| {
        if let Some(job) = job.downcast_mut::<tidb_model::Job>() {
            seen.lock().unwrap().push(job.schema_state);
        }
    });
    let _resumed = before_resumed_step(
        tidb_model::ActionType::ACTION_FLASHBACK_CLUSTER,
        |job| job.schema_state == tidb_model::SchemaState::DELETE_ONLY,
        |job| {
            // The arguments as a node without the record left them.
            let args = tidb_model::get_flashback_cluster_args(job).unwrap().unwrap();
            assert_eq!(args.read().pd_schedule_state, tidb_model::PD_SCHEDULE_SAVED);
            args.write().pd_schedule_state.clear();
            job.fill_args(Some(args));
            job.encode(true).unwrap();
        },
    );
    let time = chrono::TimeZone::timestamp_millis_opt(&chrono::Local, (ts >> 18) as i64).unwrap();
    let sql = format!("flashback cluster to timestamp '{}'", time.format("%Y-%m-%d %H:%M:%S%.6f"));
    // A nextgen node refuses FLASHBACK CLUSTER before the job (Go master
    // 872f496b83): the job is queued as a node from before that refusal did.
    let context = tidb_sessionctx::StmtContext::default().with_ddl_query(sql);
    let job =
        tidb_ddl::cluster_ddl::flashback_cluster::flashback_cluster((ts >> 18) << 18, &context);
    let refused = session
        .ddl_for_test()
        .do_ddl_job_wrapper(&context, job)
        .err()
        .map(|error| (error.code, error.message));
    tidb_keyspace::set_multi_keyspace_mode(false);
    tidb_domain_infosync::info_syncer::init_schedule_manager(None);
    let (code, message) = refused.expect("the resumed job was cancelled");
    assert_eq!(code, 1105, "{message}");
    assert!(message.contains("hands them off to the operator"), "{message}");
    let states = states.lock().unwrap().clone();
    assert!(
        !states.iter().any(|state| matches!(*state, tidb_model::SchemaState::WRITE_ONLY | tidb_model::SchemaState::WRITE_REORGANIZATION)),
        "the job advanced: {states:?}"
    );
    assert_eq!(schedule.writes.load(std::sync::atomic::Ordering::SeqCst), 0, "PD's limits were written");
    assert_eq!(schedule.config.lock().unwrap()["merge-schedule-limit"], serde_json::json!(9));
    let meta = row_text(session.run("select job_meta from mysql.tidb_ddl_history order by job_id desc limit 1")).remove(0).remove(0);
    let job: serde_json::Value = serde_json::from_str(&meta).unwrap();
    assert_eq!(job["state"], serde_json::json!(tidb_model::JobState::CANCELLED.0), "{job}");
    let warning = job["warning"].to_string();
    assert!(warning.contains("left as they are") && warning.contains("merge-schedule-limit"), "{warning}");
}

/// A keyspace runtime's DDL status provider is its keyspace's from its first
/// registration: while the second keyspace's startup is held right after
/// it registered its DDL statuses, before its keyspace identity is bound,
/// the first keyspace still reads only its own `server_id`, and the opening
/// keyspace reads its own.
#[test]
fn an_opening_keyspace_shows_its_ddl_statuses_to_no_other_keyspace() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let server_id = |keyspace: &str| {
        tidb_variable::statusvar::get_keyspace_status_vars(None, Some(keyspace)).unwrap()["server_id"].value.clone()
    };
    let _a = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let a_id = server_id("ks_a");
    let held = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let seen = held.clone();
    let hold = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/domain/afterRegisterDDLStatistics",
        move |id| {
            let id = id.downcast_ref::<String>().expect("the provider's server_id").clone();
            seen.lock().unwrap().push((id, server_id("ks_a"), server_id("ks_b")));
        },
    );
    let _b = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    drop(hold);
    let held = held.lock().unwrap().clone();
    assert!(!held.is_empty(), "the opening keyspace registered no DDL statuses");
    for (b_id, a_sees, b_sees) in &held {
        assert_ne!(b_id, &a_id);
        assert_eq!(a_sees, &a_id, "ks_a read the opening keyspace's DDL statuses");
        assert_eq!(b_sees, b_id, "the opening keyspace reads its own DDL statuses");
    }
    assert_eq!(server_id("ks_a"), a_id);
}

/// Design §6.4: the information-schema row counts come from each domain's
/// own cache. Two keyspaces hold a table under the same physical ID; one
/// has its row count in `mysql.stats_meta`, the other none: the other reads
/// zero rows, not the first keyspace's count (the cache keeps entries a
/// refresh does not mention).
#[test]
fn a_keyspace_reads_only_its_own_table_row_counts() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let (mut a, mut b) = (a_store.new_session().unwrap(), b_store.new_session().unwrap());
    for session in [&mut a, &mut b] {
        session.run("create table test.row_count_probe (id int primary key)").unwrap();
    }
    let id = |session: &mut Session| physical_id(session, "row_count_probe", None);
    assert_eq!(id(&mut a), id(&mut b), "the keyspaces' DDL histories differ");
    let table_id = id(&mut a);
    b.run("insert into test.row_count_probe values (1), (2), (3)").unwrap();
    b.run(&format!("insert into mysql.stats_meta (version, table_id, count, modify_count) values (1, {table_id}, 3, 0) on duplicate key update count = 3")).unwrap();
    a.run(&format!("delete from mysql.stats_meta where table_id = {table_id}")).unwrap();
    tidb_keyspace::set_multi_keyspace_mode(true);
    let rows = |session: &mut Session| {
        row_text(session.run(
            "select table_rows from information_schema.tables where table_schema = 'test' and table_name = 'row_count_probe'",
        ))
    };
    assert_eq!(rows(&mut b), [["3"]]);
    assert_eq!(rows(&mut a), [["0"]], "ks_a read ks_b's row count");
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// Design §6.4: the DDL job version and the global index V1 flag are not a
/// tenant's. Only the classic kernel's DDL detects them from its peers'
/// versions; a multi-keyspace node is next-generation, where no DDL writes
/// them, so opening keyspaces and running their DDL leaves the process's
/// one value as it was.
#[test]
fn opening_keyspaces_leaves_the_job_version_alone() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let version = tidb_model::get_job_ver_in_use();
    let global_index_v1 = tidb_model::index::get_global_index_v_1_supported();
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    for store in [&a_store, &b_store] {
        let mut session = store.new_session().unwrap();
        session.run("create table test.job_version_probe (a int, key i (a))").unwrap();
    }
    assert_eq!(tidb_model::get_job_ver_in_use(), version);
    assert_eq!(tidb_model::index::get_global_index_v_1_supported(), global_index_v1);
}

/// Phase 3d's gate (design §6.4, §10): two keyspaces of one node run DDL
/// at the same time with colliding job and table IDs, with ANALYZE and
/// statistics loads, and neither sees the other's: each keeps its own
/// indexes, columns, rows, job history and statistics.
#[test]
fn two_keyspaces_run_ddl_with_colliding_ids_at_once() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    // A reorganizing DDL job sizes itself from the DXF nodes and tune
    // factors in SYSTEM's storage, which it reaches through its keyspace's
    // DXF task managers.
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    let stores = [("a", 3, open("ks_a")), ("b", 5, open("ks_b"))];
    let table_id = |session: &mut Session| physical_id(session, "t", None);
    let mut ids = Vec::new();
    for (_, rows, store) in &stores {
        let mut session = store.new_session().unwrap();
        session.run("create table test.t (a int, b int)").unwrap();
        let values = (1..=*rows).map(|i| format!("({i}, {i})")).collect::<Vec<_>>().join(", ");
        session.run(&format!("insert into test.t values {values}")).unwrap();
        session.run("use test").unwrap();
        ids.push(table_id(&mut session));
    }
    assert_eq!(ids[0], ids[1], "the keyspaces' table IDs do not collide");
    let node = SharedNode::start();
    std::thread::scope(|scope| {
        for (tag, _, store) in &stores {
            scope.spawn(move || {
                let mut session = store.new_session().unwrap();
                session.run("use test").unwrap();
                session.run("set tidb_stats_load_sync_wait = 0").unwrap();
                // Each ADD INDEX analyzes the table in its job, through the
                // job's context (its done channel and timeouts).
                session.run("set tidb_stats_update_during_ddl = on").unwrap();
                for round in 0..3 {
                    for sql in [
                        format!("alter table t add index i_{tag}{round} (a)"),
                        format!("alter table t add column c_{tag}{round} int"),
                        "analyze table t".to_owned(),
                        "select * from t where a = 1 and b = 1".to_owned(),
                    ] {
                        session.run(&sql).unwrap_or_else(|error| panic!("{tag}: {sql}: {error:?}"));
                    }
                }
            });
        }
    });
    let mut jobs = Vec::new();
    for (tag, rows, store) in &stores {
        let other = if *tag == "a" { "b" } else { "a" };
        let mut session = store.new_session().unwrap();
        session.run("use test").unwrap();
        let names = |session: &mut Session, sql: &str, column: usize| -> Vec<String> {
            row_text(session.run(sql)).into_iter().map(|row| row[column].clone()).collect()
        };
        let indexes = names(&mut session, "show index from t", 2);
        assert_eq!(indexes, [format!("i_{tag}0"), format!("i_{tag}1"), format!("i_{tag}2")], "{tag}");
        let columns = names(&mut session, "show columns from t", 0);
        assert_eq!(columns, ["a".to_owned(), "b".to_owned(), format!("c_{tag}0"), format!("c_{tag}1"), format!("c_{tag}2")]);
        assert_eq!(row_text(session.run("select count(*) from t")), [[rows.to_string()]], "{tag}");
        assert_eq!(
            row_text(session.run("select count from mysql.stats_meta where table_id = (select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't')")),
            [[rows.to_string()]],
            "{tag}'s statistics"
        );
        let history = row_text(session.run(
            "select job_id, query from information_schema.ddl_jobs where table_name = 't' and query like 'alter table t add%' order by job_id",
        ));
        assert_eq!(history.len(), 6, "{tag}: {history:?}");
        assert!(history.iter().all(|row| row[1].contains(&format!("_{tag}")) && !row[1].contains(&format!("_{other}"))), "{tag}: {history:?}");
        jobs.push(history.into_iter().map(|row| row[0].clone()).collect::<std::collections::BTreeSet<_>>());
    }
    drop(node);
    assert!(!jobs[0].is_disjoint(&jobs[1]), "the keyspaces' job IDs do not collide: {jobs:?}");
}

/// SELECT ... INTO OUTFILE writes the server's own disk, which belongs to its
/// operator and to every tenant at once: a multi-keyspace node refuses it
/// with `ER_NOT_SUPPORTED_YET` (1235) and makes no file. A single-keyspace
/// node writes the file as before.
#[test]
fn a_multi_keyspace_node_refuses_select_into_outfile() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let store = MockStoreDomain::create().unwrap();
    let mut session = store.new_session().unwrap();
    let file = std::env::temp_dir().join(format!("mk-outfile-{}.csv", std::process::id()));
    let sql = format!("select 1 into outfile '{}'", file.display());
    tidb_keyspace::set_multi_keyspace_mode(true);
    let (code, message) = refusal(&mut session, &sql).expect("the server's disk is refused");
    assert_eq!(code, 1235, "{message}");
    assert!(!file.exists(), "the refused statement made a file");
    tidb_keyspace::set_multi_keyspace_mode(false);
    session.run(&sql).unwrap();
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "1\n");
    std::fs::remove_file(&file).unwrap();
}

/// Multi-keyspace mode as a node boots it: a thread that reads the vardef
/// statics must carry its tenant's (`tidb-server`'s `cluster_boot`), until
/// the guard drops.
struct SharedNode;

impl SharedNode {
    fn start() -> Self {
        tidb_keyspace::set_multi_keyspace_mode(true);
        tidb_vardef::snapshot::require_entered_scope(true);
        Self
    }
}

impl Drop for SharedNode {
    fn drop(&mut self) {
        tidb_vardef::snapshot::require_entered_scope(false);
        tidb_keyspace::set_multi_keyspace_mode(false);
    }
}

/// Both stores own the same numeric table and column. Planning in A must
/// queue the histogram only in A, even if B's loader runs first.
#[test]
fn asynchronous_demand_stays_with_the_domain_that_planned() {
    use tidb_session::domain::mock_store::{set_stats_lease_for_test, MockTenant};

    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    // A positive lease leaves the analyzed histogram evicted until requested.
    set_stats_lease_for_test(Some(std::time::Duration::from_secs(3)));
    let a = MockTenant::open("ks_a", &system, None);
    let b = MockTenant::open("ks_b", &system, None);
    set_stats_lease_for_test(None);
    let (mut a, mut b) = (a.unwrap(), b.unwrap());
    // A's own periodic loader could consume the request while we drain B.
    // Join both loaders before creating demand, then drive each pass below.
    a.stop_async_stats_loader().unwrap();
    b.stop_async_stats_loader().unwrap();
    let _node = SharedNode::start();
    let prepare = |store: &MockTenant| {
        let mut session = store.new_session().unwrap();
        for sql in [
            "use test",
            "create table t (v int)",
            "insert into t values (1), (2), (3)",
            "flush stats_delta t cluster",
            "analyze table t all columns",
            "set tidb_stats_load_sync_wait = 0",
        ] {
            session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        let id = row_text(session.run(
            "select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'",
        ))[0][0].parse::<i64>().unwrap();
        (session, id)
    };
    let (mut sa, table_id) = prepare(&a);
    let (mut sb, other_id) = prepare(&b);
    assert_eq!(table_id, other_id);
    let status = |session: &mut Session| {
        row_text(session.run("show stats_histograms where table_name = 't'"))[0][10].clone()
    };
    let queued = |store: &MockTenant| {
        store.factory().load_workers().async_load_items().iter().any(|request| {
            let item = &request.table_item_id;
            item.table_id == table_id && item.id == 1 && !item.is_index
        })
    };
    let drain = |store: &MockTenant| {
        let _scope = tidb_vardef::snapshot::enter(store.scope());
        let _syncer = tidb_domain_infosync::info_syncer::enter(store.info_syncer());
        store.load_needed_histograms().unwrap();
    };
    assert_eq!(status(&mut sa), "allEvicted");
    assert_eq!(status(&mut sb), "allEvicted");
    assert!(!queued(&a) && !queued(&b));
    assert_eq!(row_text(sa.run("select v from t where v = 2")), [["2"]]);
    assert!(queued(&a));
    assert!(!queued(&b));
    drain(&b);
    assert!(queued(&a), "B drained A's request");
    assert_eq!(status(&mut sb), "allEvicted");
    drain(&a);
    assert!(!queued(&a));
    assert_eq!(status(&mut sa), "allLoaded");
    assert_eq!(status(&mut sb), "allEvicted");
}

/// Go broadcasts ANALYZE's flush and the CLUSTER statistics and binding
/// statements to every TiDB. A node that serves several keyspaces runs each
/// one itself, in the statement's own keyspace (design §6.8), and the
/// statement's workers -- ANALYZE's, and a UNION's -- read that keyspace's
/// settings: two tenants at once get their own rows, buckets and bindings.
#[test]
fn two_keyspaces_analyze_and_broadcast_at_once() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    let tenants = [("a", 20, 2, open("ks_a")), ("b", 40, 4, open("ks_b"))];
    let _node = SharedNode::start();
    std::thread::scope(|scope| {
        for (tag, rows, buckets, store) in &tenants {
            scope.spawn(move || {
                let mut session = store.new_session().unwrap();
                let mut run = |sql: &str| {
                    let result = session.run(sql).unwrap_or_else(|error| panic!("{tag}: {sql}: {error:?}"));
                    match result {
                        tidb_session::StmtResult::Rows(rows) => {
                            rows.into_iter().map(|row| row.iter().map(cell_text).collect::<Vec<_>>()).collect()
                        }
                        _ => Vec::new(),
                    }
                };
                run(&format!("set global tidb_analyze_default_num_buckets = {buckets}"));
                run("set global tidb_analyze_default_num_topn = 0");
                run("use test");
                run("create table t (a int, b int, key i (a))");
                let values = (1..=*rows).map(|i| format!("({i}, {i})")).collect::<Vec<_>>().join(", ");
                run(&format!("insert into t values {values}"));
                run(&format!("create global binding for select * from t where a = 1 using select /* {tag} */ * from t use index (i) where a = 1"));
                let table = run("select tidb_table_id from information_schema.tables where table_schema = 'test' and table_name = 't'")[0][0].clone();
                for sql in [
                    "flush stats_delta t cluster",
                    "analyze table t all columns",
                    "refresh stats t full cluster",
                    "admin reload cluster bindings",
                ] {
                    run(sql);
                    assert!(run("show warnings").iter().all(|warning| !warning[2].contains("TiDB server")), "{tag}: {sql}");
                }
                assert_eq!(run(&format!("select count from mysql.stats_meta where table_id = {table}")), [[rows.to_string()]], "{tag}");
                assert_eq!(
                    run(&format!("select count(*) from mysql.stats_buckets where table_id = {table} and is_index = 1")),
                    [[buckets.to_string()]],
                    "{tag}'s buckets"
                );
                assert_eq!(run("show global bindings").len(), 1, "{tag}'s bindings");
                // Every child of the union reads the store on a worker.
                assert_eq!(
                    run("select count(*) from (select a from t where b > 0 union all select a from t where b > 0) u"),
                    [[(2 * rows).to_string()]],
                    "{tag}"
                );
            });
        }
    });
}

/// The session's `@@tidb_last_ddl_info`: its query and `seq_num`.
fn last_ddl_info(session: &mut Session) -> (String, u64) {
    let row = row_text(session.run(
        "select json_unquote(json_extract(@@tidb_last_ddl_info, '$.query')), json_extract(@@tidb_last_ddl_info, '$.seq_num')",
    ));
    (
        row[0][0].clone(),
        row[0][1].parse().expect("a sequence number"),
    )
}

/// The `job.SeqNum` of the finished job of `query` in the session
/// keyspace's `mysql.tidb_ddl_history`.
fn history_seq_num(session: &mut Session, query: &str) -> u64 {
    let rows = row_text(session.run(&format!(
        "select json_extract(convert(job_meta using utf8mb4), '$.seq_num') from mysql.tidb_ddl_history \
         where json_unquote(json_extract(convert(job_meta using utf8mb4), '$.query')) = '{query}'"
    )));
    assert_eq!(rows.len(), 1, "one history job of {query:?}: {rows:?}");
    rows[0][0].parse().expect("a sequence number")
}

/// Phase 3d (design §6.4): a finished DDL job's sequence number belongs to
/// its keyspace. Go's owner numbers the job when its job scheduler finishes
/// it (`finishDDLJob`, `job.SeqNum = w.seqAllocator.Add(1)`), and the
/// submitting session reports the history job's number
/// (`recordLastDDLInfo`). Two keyspaces of one node run DDL in turn, the
/// other keyspace's DDL between each of a keyspace's own: each session's
/// `@@tidb_last_ddl_info.seq_num` is its own job's in its keyspace's
/// history, and moves by exactly one per own DDL, however many jobs the
/// other keyspace finished in between.
#[test]
fn each_keyspace_numbers_its_own_finished_ddl_jobs() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    tidb_keyspace::set_multi_keyspace_mode(true);
    let mut sessions = [
        ("a", a_store.new_session().unwrap()),
        ("b", b_store.new_session().unwrap()),
    ];
    for (_, session) in &mut sessions {
        session.run("use test").unwrap();
    }
    let mut last: [Option<u64>; 2] = [None, None];
    for round in 0..4 {
        for (index, (tag, session)) in sessions.iter_mut().enumerate() {
            // Each keyspace runs a different number of jobs per round, so a
            // shared count would move each by the other's.
            let own = if index == 0 { 1 } else { round + 1 };
            for job in 0..own {
                let query = format!("create table t_{tag}_{round}_{job} (a int)");
                session
                    .run(&query)
                    .unwrap_or_else(|error| panic!("{query}: {error:?}"));
                let (reported_query, seq_num) = last_ddl_info(session);
                assert_eq!(reported_query, query, "{tag}");
                assert_eq!(
                    seq_num,
                    history_seq_num(session, &query),
                    "{tag}: @@tidb_last_ddl_info.seq_num is the history job's"
                );
                if let Some(previous) = last[index] {
                    assert_eq!(
                        seq_num,
                        previous + 1,
                        "{tag}: one more per own DDL ({query})"
                    );
                }
                last[index] = Some(seq_num);
            }
        }
    }
    tidb_keyspace::set_multi_keyspace_mode(false);
}

/// Design §6.8 (phase 3e): two keyspaces of one node read only their own
/// diagnostics from the process-wide owners. Both run the same statement:
/// each sees only its own statement-summary rows (current, history,
/// `CLUSTER_` and cumulative) and its own `ADMIN SHOW SLOW` entries, never
/// the evicted rollup; each sees only its own deadlocks; `SHOW STATUS`
/// reports each keyspace's own DDL statuses. The sources that cannot tell
/// keyspaces apart are refused or read as empty.
#[test]
fn a_tenant_reads_only_its_own_diagnostics() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    // The mock bootstrap's resource-group DDL is refused in
    // multi-keyspace mode, so the keyspaces open before the mode is on.
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let (mut a, mut b) = (a_store.new_session().unwrap(), b_store.new_session().unwrap());
    // A user's statements, which the summary records (an internal
    // session's are not).
    a.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    b.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    tidb_keyspace::set_multi_keyspace_mode(true);
    let run = |session: &mut Session, sql: &str| {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    };
    let one = |session: &mut Session, sql: &str| -> String {
        row_text(session.run(sql)).into_iter().next().and_then(|row| row.into_iter().next()).unwrap_or_default()
    };

    // The statement summary, keyed by keyspace.
    tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.clear();
    for _ in 0..2 {
        run(&mut a, "select 1 as tenant_probe");
    }
    run(&mut b, "select 1 as tenant_probe");
    let probe = "where digest_text like '%tenant_probe%'";
    for (session, want) in [(&mut a, "2"), (&mut b, "1")] {
        for table in ["statements_summary", "statements_summary_history", "cluster_statements_summary"] {
            assert_eq!(one(session, &format!("select sum(exec_count) from information_schema.{table} {probe}")), want, "{table}");
        }
        assert_eq!(one(session, &format!("select count(*) from information_schema.tidb_statements_stats {probe}")), "1");
        assert_eq!(one(session, "select count(*) from information_schema.statements_summary_evicted"), "0");
        assert_eq!(one(session, "select count(*) from information_schema.statements_summary where digest is null"), "0");
    }

    // ADMIN SHOW SLOW, one memory per keyspace.
    tidb_keyspace::set_multi_keyspace_mode(false);
    run(&mut a, "set global tidb_slow_log_threshold = 0");
    tidb_keyspace::set_multi_keyspace_mode(true);
    run(&mut a, "select 'tenant slow probe a'");
    run(&mut b, "select 'tenant slow probe b'");
    let slow = |session: &mut Session| -> Vec<String> {
        row_text(session.run("admin show slow recent 100"))
            .into_iter()
            .map(|row| row[0].clone())
            .filter(|sql| sql.contains("tenant slow probe"))
            .collect()
    };
    assert_eq!(slow(&mut a), ["select 'tenant slow probe a'"]);
    assert_eq!(slow(&mut b), ["select 'tenant slow probe b'"]);
    tidb_keyspace::set_multi_keyspace_mode(false);
    run(&mut a, "set global tidb_slow_log_threshold = 300");
    tidb_keyspace::set_multi_keyspace_mode(true);

    // Deadlocks, recorded with the detecting transaction's keyspace.
    tidb_deadlockhistory::recording::configure_deadlock_history(10, false);
    let record = || tidb_deadlockhistory::DeadlockRecord {
        occur_time: tidb_datatype::Time::new(
            tidb_datatype::CoreTime::from_date(2026, 11, 25, 9, 0, 0, 0),
            tidb_datatype::TimeType::Timestamp,
            6,
        )
        .unwrap(),
        wait_chain: vec![tidb_deadlockhistory::WaitChainItem {
            sql_digest: String::new(),
            key: Vec::new(),
            all_sql_digests: Vec::new(),
            try_lock_txn: 1,
            txn_holding_lock: 2,
        }],
        id: 0,
        is_retryable: false,
    };
    tidb_deadlockhistory::GLOBAL_DEADLOCK_HISTORY.push_in_keyspace("ks_a", record());
    tidb_deadlockhistory::GLOBAL_DEADLOCK_HISTORY.push_in_keyspace("ks_a", record());
    tidb_deadlockhistory::GLOBAL_DEADLOCK_HISTORY.push_in_keyspace("ks_b", record());
    assert_eq!(one(&mut a, "select count(*) from information_schema.deadlocks"), "2");
    assert_eq!(one(&mut b, "select count(*) from information_schema.cluster_deadlocks"), "1");
    tidb_deadlockhistory::recording::configure_deadlock_history(0, false);

    // SHOW STATUS: each domain's DDL statuses are its keyspace's.
    let status = |session: &mut Session, name: &str| -> String {
        row_text(session.run(&format!("show status like '{name}'"))).remove(0).remove(1)
    };
    let (a_version, b_version) = (status(&mut a, "ddl_schema_version"), status(&mut b, "ddl_schema_version"));
    run(&mut a, "create table test.status_probe (a int)");
    assert_ne!(status(&mut a, "ddl_schema_version"), a_version, "the keyspace's own DDL shows");
    assert_eq!(status(&mut b, "ddl_schema_version"), b_version, "another keyspace's DDL does not");

    // No keyspace-correct source: refused, or nothing.
    for sql in [
        "select * from metrics_schema.up",
        "select * from performance_schema.tidb_profile_cpu",
    ] {
        let (code, message) = refusal(&mut b, sql).unwrap_or_else(|| panic!("{sql} ran"));
        assert_eq!(code, 1235, "{sql}: {message}");
    }
    // Client errors: each keyspace counts, reads and flushes its own.
    use tidb_errno::infoschema::{increment_error_in, increment_warning_in};
    let errors = |session: &mut Session, table: &str| {
        row_text(session.run(&format!("select * from information_schema.client_errors_summary_{table}")))
    };
    for keyspace in ["ks_a", "ks_b"] {
        tidb_errno::infoschema::flush_stats_in(keyspace);
    }
    increment_error_in("ks_a", 1064, "ks_a.u", "h");
    increment_error_in("ks_a", 1064, "ks_a.u", "h");
    increment_warning_in("ks_b", 1146, "ks_b.u", "h");
    let counts = |rows: Vec<Vec<String>>, first: usize| -> Vec<Vec<String>> {
        rows.into_iter().map(|row| [first, first + 2, first + 3].map(|column| row[column].clone()).to_vec()).collect()
    };
    assert_eq!(counts(errors(&mut a, "global"), 0), [["1064", "2", "0"]]);
    assert_eq!(counts(errors(&mut b, "global"), 0), [["1146", "0", "1"]]);
    assert_eq!(counts(errors(&mut a, "by_host"), 1), [["1064", "2", "0"]]);
    assert_eq!(errors(&mut b, "by_user")[0][0], "ks_b.u");
    run(&mut a, "flush client_errors_summary");
    assert!(errors(&mut a, "global").is_empty() && errors(&mut a, "by_user").is_empty());
    assert_eq!(errors(&mut b, "global").len(), 1, "another keyspace's counters stay");
}

/// Each keyspace runtime keeps its own PD managers (Go's `InfoSyncer`,
/// design §6.2): opening a second keyspace leaves the first one's label
/// rules and placement where they were. Before, the second open replaced
/// the process's managers, so the first keyspace's `ATTRIBUTES` lost its
/// rule and its range placement no longer held its policy.
#[test]
fn each_keyspace_keeps_its_own_pd_managers() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let mut a = a_store.new_session().unwrap();
    for sql in [
        "use test",
        "create table t (a int)",
        "alter table t attributes = 'merge_option=deny'",
        "create placement policy p1 followers = 1",
        "alter range global placement policy p1",
    ] {
        a.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let mut b = b_store.new_session().unwrap();

    let attributes = "select attributes from information_schema.attributes where id like '%schema/test/t'";
    assert_eq!(row_text(a.run(attributes)), [["\"merge_option=deny\""]]);
    let (code, message) = refusal(&mut a, "drop placement policy p1").expect("the range uses p1");
    assert_eq!(code, 8241, "{message}");
    // The other keyspace sees neither.
    assert!(row_text(b.run(attributes)).is_empty());
    for sql in ["create placement policy p1 followers = 1", "drop placement policy p1"] {
        assert_eq!(refusal(&mut b, sql), None, "{sql}");
    }
    assert_eq!(refusal(&mut a, "alter range global placement policy default"), None);
    assert_eq!(refusal(&mut a, "drop placement policy p1"), None);
}

/// The keyspace codec of a mock store's domain.
fn keyspace_codec(store: &MockStoreDomain) -> tikv_client::request::ApiV2Codec {
    *store.info_syncer().codec().expect("a keyspace store")
}

/// Go `hex.EncodeToString`.
fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `start_key`..`end_key` of a label rule's first range.
fn label_rule_range(rule: &tidb_ddl_label::Rule) -> (String, String) {
    let data = rule.data.as_ref().expect("a key-range rule").read().clone();
    let range = &data[0];
    (range["start_key"].as_str().unwrap().to_owned(), range["end_key"].as_str().unwrap().to_owned())
}

/// Label rules of two keyspaces on one node (design §6.2). A DDL step
/// builds a rule's ID and range with its keyspace's codec (Go
/// `jobCtx.store.GetCodec()`), so the same table name under the same table
/// ID in two keyspaces gets two rules in PD, `keyspace/<id>/schema/test/t`,
/// each over its own keyspace's keys. Each keyspace's ATTRIBUTES lists only
/// its own rule, and RENAME and TRUNCATE in one keyspace move only its own.
/// Before, a multi-keyspace node refused `ATTRIBUTES` (1235) and wrote no
/// label rule.
#[test]
fn two_keyspaces_keep_their_own_label_rules() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let stores = [
        ("deny", MockStoreDomain::create_for_keyspace("ks_a").unwrap()),
        ("allow", MockStoreDomain::create_for_keyspace("ks_b").unwrap()),
    ];
    tidb_keyspace::set_multi_keyspace_mode(true);
    // PD's label rules, which both keyspaces reach.
    let pd = std::sync::Arc::new(tidb_domain_infosync::label_manager::MockLabelManager::default());
    let mut sessions = Vec::new();
    for (option, store) in &stores {
        store.info_syncer().init_label_rule_manager(Some(pd.clone()));
        let mut session = store.new_session().unwrap();
        for sql in [
            "use test".to_owned(),
            "create table t (a int)".to_owned(),
            format!("alter table t attributes = 'merge_option={option}'"),
        ] {
            session.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        sessions.push(session);
    }
    let table_id = physical_id(&mut sessions[0], "t", None);
    assert_eq!(physical_id(&mut sessions[1], "t", None), table_id, "the table IDs collide");

    let rules = || {
        tidb_domain_infosync::label_manager::LabelRuleManager::get_all_label_rules(&*pd, &tidb_ddl_label::CodecV1)
            .unwrap()
    };
    let rule_id = |store: &MockStoreDomain, table: &str| {
        format!("keyspace/{}/schema/test/{table}", keyspace_codec(store).keyspace_id())
    };
    let expected_range = |store: &MockStoreDomain, id: i64| {
        let (start, end) = keyspace_codec(store).encode_region_range(
            &tidb_tablecodec::table_key::gen_table_prefix(id),
            &tidb_tablecodec::table_key::gen_table_prefix(id + 1),
        );
        (hex_lower(&start), hex_lower(&end))
    };
    let stored = rules();
    assert_eq!(stored.len(), 2, "{stored:?}");
    for (option, store) in &stores {
        let rule = stored.iter().find(|rule| rule.id == rule_id(store, "t")).expect("the keyspace's rule");
        assert_eq!(label_rule_range(rule), expected_range(store, table_id));
        assert_eq!(
            tidb_ddl_label::restore_region_labels(&rule.labels.snapshot()),
            format!("\"merge_option={option}\"")
        );
    }
    let attributes = "select id, attributes from information_schema.attributes";
    for ((option, _), session) in stores.iter().zip(&mut sessions) {
        assert_eq!(
            row_text(session.run(attributes)),
            [["schema/test/t".to_owned(), format!("\"merge_option={option}\"")]]
        );
    }

    // One keyspace's RENAME and TRUNCATE move only its own rule.
    assert_eq!(refusal(&mut sessions[0], "rename table t to t2"), None);
    assert_eq!(refusal(&mut sessions[1], "truncate table t"), None);
    let truncated = physical_id(&mut sessions[1], "t", None);
    let stored = rules();
    let ids = stored.iter().map(|rule| rule.id.clone()).collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids, [rule_id(&stores[0].1, "t2"), rule_id(&stores[1].1, "t")].into_iter().collect());
    for (store, table, id) in [(&stores[0].1, "t2", table_id), (&stores[1].1, "t", truncated)] {
        let rule = stored.iter().find(|rule| rule.id == rule_id(store, table)).unwrap();
        assert_eq!(label_rule_range(rule), expected_range(store, id), "{table}");
    }
    assert_eq!(row_text(sessions[0].run("select id from information_schema.attributes")), [["schema/test/t2"]]);
    assert_eq!(row_text(sessions[1].run("select id from information_schema.attributes")), [["schema/test/t"]]);
}

/// Placement of two keyspaces on one node (design §6.2). PD keeps one
/// namespace of rule groups, so a keyspace's bundle is keyed and ranged by
/// its keyspace where it meets PD: two keyspaces whose tables share a table
/// ID put two bundles, `keyspace-<id>-TiDB_DDL_<table ID>`, each over its
/// own keyspace's keys and with its own policy, and a keyspace's `ALTER
/// RANGE global` covers only its keyspace. Each keyspace's policies and its
/// range placement are its own, and TRUNCATE in one keyspace moves only its
/// own bundle. Before, a multi-keyspace node refused placement DDL (1235).
#[test]
fn two_keyspaces_keep_their_own_placement() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let stores = [
        (1_i64, MockStoreDomain::create_for_keyspace("ks_a").unwrap()),
        (2, MockStoreDomain::create_for_keyspace("ks_b").unwrap()),
    ];
    tidb_keyspace::set_multi_keyspace_mode(true);
    // PD's placement rules, which both keyspaces reach.
    let pd = std::sync::Arc::new(tidb_domain_infosync::placement_manager::MockPlacementManager::default());
    let mut sessions = Vec::new();
    for (followers, store) in &stores {
        store.info_syncer().init_placement_manager(Some(pd.clone()));
        let mut session = store.new_session().unwrap();
        for sql in [
            "use test".to_owned(),
            format!("create placement policy p1 followers = {followers}"),
            "create table t (a int) placement policy = p1".to_owned(),
        ] {
            session.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        sessions.push(session);
    }
    let table_id = physical_id(&mut sessions[0], "t", None);
    assert_eq!(physical_id(&mut sessions[1], "t", None), table_id, "the table IDs collide");

    let stored = |store: &MockStoreDomain, id: &str| {
        let group = format!("keyspace-{}-{id}", keyspace_codec(store).keyspace_id());
        tidb_domain_infosync::placement_manager::PlacementManager::get_rule_bundle(&*pd, &group).unwrap()
    };
    let table_range = |store: &MockStoreDomain, id: i64| {
        let (start, end) = keyspace_codec(store).encode_region_range(
            &tidb_tablecodec::table_key::gen_table_prefix(id),
            &tidb_tablecodec::table_key::gen_table_prefix(id + 1),
        );
        (hex_lower(&start), hex_lower(&end))
    };
    for (followers, store) in &stores {
        let bundle = stored(store, &tidb_placement::group_id(table_id));
        let group = format!("keyspace-{}-TiDB_DDL_{table_id}", keyspace_codec(store).keyspace_id());
        assert_eq!(bundle.id, group);
        assert!(!bundle.rules.is_empty());
        for rule in &bundle.rules {
            assert_eq!(rule.group_id, group);
            assert_eq!((rule.start_key_hex.clone(), rule.end_key_hex.clone()), table_range(store, table_id));
        }
        // The keyspace's own policy: a leader and its followers.
        assert_eq!(bundle.rules.iter().map(|rule| rule.count).sum::<i64>(), followers + 1);
    }
    let policies = "select policy_name, followers from information_schema.placement_policies";
    for ((followers, _), session) in stores.iter().zip(&mut sessions) {
        assert_eq!(row_text(session.run(policies)), [["p1".to_owned(), followers.to_string()]]);
    }

    // A keyspace's global range is its keyspace's keys.
    assert_eq!(refusal(&mut sessions[0], "alter range global placement policy p1"), None);
    let global = stored(&stores[0].1, tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL);
    let (start, end) = keyspace_codec(&stores[0].1).encode_region_range(&[], &[]);
    assert_eq!(
        (global.rules[0].start_key_hex.clone(), global.rules[0].end_key_hex.clone()),
        (hex_lower(&start), hex_lower(&end))
    );
    assert!(stored(&stores[1].1, tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL).rules.is_empty());
    let (code, message) = refusal(&mut sessions[0], "drop placement policy p1").expect("the range uses p1");
    assert_eq!(code, 8241, "{message}");
    assert_eq!(refusal(&mut sessions[0], "alter range global placement policy default"), None);

    // One keyspace's TRUNCATE puts only its own bundle (the old one stays
    // until GC, as in Go).
    let before = stored(&stores[0].1, &tidb_placement::group_id(table_id));
    assert_eq!(refusal(&mut sessions[1], "truncate table t"), None);
    let truncated = physical_id(&mut sessions[1], "t", None);
    assert_eq!(stored(&stores[0].1, &tidb_placement::group_id(table_id)), before);
    let bundle = stored(&stores[1].1, &tidb_placement::group_id(truncated));
    assert_eq!(
        (bundle.rules[0].start_key_hex.clone(), bundle.rules[0].end_key_hex.clone()),
        table_range(&stores[1].1, truncated)
    );
}

/// PD's resource manager as the node's keyspaces reach it: one store of
/// groups keyed by keyspace ID, which each runtime's client names (Go's
/// `ResourceGroup.KeyspaceId`, which the store's PD client fills in).
#[derive(Default)]
struct KeyspacedResourceManager(tidb_goruntime::sync::Mutex<std::collections::BTreeMap<(u32, String), tidb_proto::resource_manager::ResourceGroup>>);

/// One keyspace's view of [`KeyspacedResourceManager`].
struct KeyspaceResourceClient {
    pd: std::sync::Arc<KeyspacedResourceManager>,
    keyspace_id: u32,
}

impl tidb_domain_infosync::resource_manager_client::ResourceManagerClient for KeyspaceResourceClient {
    fn add_resource_group(&self, group: tidb_proto::resource_manager::ResourceGroup) -> Result<String, String> {
        let mut groups = self.pd.0.lock().unwrap();
        let key = (self.keyspace_id, group.name.clone());
        if groups.contains_key(&key) {
            return Err(format!("the group {} already exists", group.name));
        }
        groups.insert(key, group);
        Ok("Success!".to_owned())
    }
    fn modify_resource_group(&self, group: tidb_proto::resource_manager::ResourceGroup) -> Result<String, String> {
        self.pd.0.lock().unwrap().insert((self.keyspace_id, group.name.clone()), group);
        Ok("Success!".to_owned())
    }
    fn delete_resource_group(&self, name: &str) -> Result<String, String> {
        self.pd.0.lock().unwrap().remove(&(self.keyspace_id, name.to_owned()));
        Ok("Success!".to_owned())
    }
    fn get_resource_group(&self, name: &str) -> Result<tidb_proto::resource_manager::ResourceGroup, String> {
        self.pd.0.lock().unwrap().get(&(self.keyspace_id, name.to_owned())).cloned()
            .ok_or_else(|| format!("the group {name} does not exist"))
    }
    fn list_resource_groups(&self) -> Result<Vec<tidb_proto::resource_manager::ResourceGroup>, String> {
        Ok(self.pd.0.lock().unwrap().iter()
            .filter(|((keyspace_id, _), _)| *keyspace_id == self.keyspace_id)
            .map(|(_, group)| group.clone())
            .collect())
    }
}

/// Resource groups of two keyspaces on one node (design §6.2). Each
/// runtime's resource-group jobs write PD's resource manager through its own
/// client, which names its keyspace, so two keyspaces create, alter and
/// drop groups of the same name independently: PD holds one group per
/// keyspace, and each keyspace's RESOURCE_GROUPS lists only its own. Before,
/// a multi-keyspace node refused resource-group DDL (1235).
#[test]
fn two_keyspaces_keep_their_own_resource_groups() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    let stores = [
        (100, MockStoreDomain::create_for_keyspace("ks_a").unwrap()),
        (200, MockStoreDomain::create_for_keyspace("ks_b").unwrap()),
    ];
    let pd = std::sync::Arc::new(KeyspacedResourceManager::default());
    let mut sessions = Vec::new();
    for (ru, store) in &stores {
        let keyspace_id = keyspace_codec(store).keyspace_id();
        // The keyspace's bootstrapped `default` group moves along.
        let default = store.info_syncer().resource_manager_client().get_resource_group("default").unwrap();
        pd.0.lock().unwrap().insert((keyspace_id, "default".to_owned()), default);
        let client = KeyspaceResourceClient { pd: pd.clone(), keyspace_id };
        store.info_syncer().init_resource_manager_client(Some(std::sync::Arc::new(client)));
        let mut session = store.new_session().unwrap();
        for sql in [format!("create resource group rg1 ru_per_sec = {ru}"), "create resource group rg2 ru_per_sec = 10".to_owned()] {
            session.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        sessions.push(session);
    }
    assert_eq!(refusal(&mut sessions[0], "alter resource group rg1 ru_per_sec = 150"), None);
    assert_eq!(refusal(&mut sessions[1], "drop resource group rg2"), None);

    let held = pd.0.lock().unwrap().keys().filter(|(_, name)| name != "default").cloned().collect::<Vec<_>>();
    let [a_id, b_id] = [&stores[0].1, &stores[1].1].map(|store| keyspace_codec(store).keyspace_id());
    let mut expected = vec![(a_id, "rg1".to_owned()), (a_id, "rg2".to_owned()), (b_id, "rg1".to_owned())];
    expected.sort();
    assert_eq!(held, expected);
    let ru_of = |keyspace_id: u32| {
        let groups = pd.0.lock().unwrap();
        let group = &groups[&(keyspace_id, "rg1".to_owned())];
        group.r_u_settings.as_ref().unwrap().r_u.as_ref().unwrap().settings.as_ref().unwrap().fill_rate
    };
    assert_eq!((ru_of(a_id), ru_of(b_id)), (150, 200));

    let groups = "select name, ru_per_sec from information_schema.resource_groups where name != 'default' order by name";
    assert_eq!(row_text(sessions[0].run(groups)), [["rg1", "150"], ["rg2", "10"]]);
    assert_eq!(row_text(sessions[1].run(groups)), [["rg1", "200"]]);
}

/// A keyspace's resource manager that records the groups its PD resource
/// controller looks up.
struct LookupRecordingClient {
    inner: std::sync::Arc<dyn tidb_domain_infosync::resource_manager_client::ResourceManagerClient>,
    lookups: std::sync::Arc<tidb_goruntime::sync::Mutex<Vec<String>>>,
}

impl tidb_domain_infosync::resource_manager_client::ResourceManagerClient for LookupRecordingClient {
    fn add_resource_group(&self, group: tidb_proto::resource_manager::ResourceGroup) -> Result<String, String> {
        self.inner.add_resource_group(group)
    }
    fn modify_resource_group(&self, group: tidb_proto::resource_manager::ResourceGroup) -> Result<String, String> {
        self.inner.modify_resource_group(group)
    }
    fn delete_resource_group(&self, name: &str) -> Result<String, String> {
        self.inner.delete_resource_group(name)
    }
    fn get_resource_group(&self, name: &str) -> Result<tidb_proto::resource_manager::ResourceGroup, String> {
        self.lookups.lock().unwrap().push(name.to_owned());
        self.inner.get_resource_group(name)
    }
    fn list_resource_groups(&self) -> Result<Vec<tidb_proto::resource_manager::ResourceGroup>, String> {
        self.inner.list_resource_groups()
    }
}

/// The KV RPCs `controller` has charged to `group` so far.
fn charged_rpcs(controller: &tikv_client::pd_resource_group::controller::ResourceGroupsController, group: &str) -> f64 {
    controller
        .get_resource_group_consumption(group)
        .map_or(0.0, |consumption| consumption.kv_read_rpc_count + consumption.kv_write_rpc_count)
}

/// Runs a statement that writes and reads TiKV in `session`, under `group`.
fn run_under_group(session: &mut Session, group: &str, table: &str) {
    for sql in [
        "use test".to_owned(),
        format!("set resource group {group}"),
        format!("create table if not exists {table} (id int primary key, v int)"),
        format!("insert into {table} values (1, 1) on duplicate key update v = v + 1"),
        format!("select v from {table} where id = 1"),
        format!("select count(*) from {table}"),
    ] {
        session.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
}

/// client-go's resource-control interceptor is one process-wide value (Go
/// TiDB serves one keyspace per process); on a multi-keyspace node each
/// keyspace's store carries its own controller instead (design §6.2). So a
/// keyspace's TiKV requests are charged to its own keyspace's controller,
/// whichever keyspace opened last: a group of the same name in another
/// keyspace is never charged, a group only one keyspace has is never looked
/// up in the other (before, its statements failed with "resource group does
/// not exist" there), and closing one keyspace leaves the others charged.
#[test]
fn each_keyspace_charges_its_own_resource_group_controller() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    let switch_was_on = tikv_client::resource_control_enabled();
    tikv_client::enable_resource_control();
    struct RestoreSwitch(bool);
    impl Drop for RestoreSwitch {
        fn drop(&mut self) {
            if !self.0 {
                tikv_client::disable_resource_control();
            }
        }
    }
    let _switch = RestoreSwitch(switch_was_on);

    // Keyspace B opens last: before, its controller was the process's.
    let a = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let mut lookups = Vec::new();
    for store in [&a, &b] {
        let recorded = std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let inner = store.info_syncer().resource_manager_client();
        store.info_syncer().init_resource_manager_client(Some(std::sync::Arc::new(LookupRecordingClient {
            inner,
            lookups: recorded.clone(),
        })));
        lookups.push(recorded);
    }
    let looked_up = |keyspace: usize, group: &str| lookups[keyspace].lock().unwrap().iter().any(|name| name == group);
    let (a_rc, b_rc) = (a.resource_groups_controller(), b.resource_groups_controller());
    assert!(!std::sync::Arc::ptr_eq(&a_rc, &b_rc));

    let mut a_session = a.new_session().unwrap();
    let mut b_session = b.new_session().unwrap();
    // `shared` exists in both keyspaces; `only_a` only in A.
    for sql in ["create resource group shared ru_per_sec = 1000000", "create resource group only_a ru_per_sec = 1000000"] {
        a_session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    b_session.run("create resource group shared ru_per_sec = 1000000").unwrap();

    // A's statements are charged to A's controller only.
    let b_shared = charged_rpcs(&b_rc, "shared");
    run_under_group(&mut a_session, "shared", "t");
    assert!(charged_rpcs(&a_rc, "shared") > 0.0, "keyspace A's own controller charged nothing");
    assert_eq!(charged_rpcs(&b_rc, "shared"), b_shared, "keyspace A's requests were charged to keyspace B");

    // And B's to B's only.
    let a_shared = charged_rpcs(&a_rc, "shared");
    run_under_group(&mut b_session, "shared", "t");
    assert!(charged_rpcs(&b_rc, "shared") > b_shared, "keyspace B's own controller charged nothing");
    assert_eq!(charged_rpcs(&a_rc, "shared"), a_shared, "keyspace B's requests were charged to keyspace A");

    // A group only A has works in A, and B's controller never looks it up.
    run_under_group(&mut a_session, "only_a", "t");
    assert!(charged_rpcs(&a_rc, "only_a") > 0.0);
    assert!(looked_up(0, "only_a"));
    assert!(!looked_up(1, "only_a"), "keyspace B looked up keyspace A's group");
    assert!(b_rc.get_resource_group_consumption("only_a").is_none());

    // Closing A leaves B charged.
    drop(a_session);
    assert_eq!(std::sync::Arc::strong_count(&a), 1, "keyspace A's domain is still held");
    drop(a);
    let b_shared = charged_rpcs(&b_rc, "shared");
    run_under_group(&mut b_session, "shared", "t");
    assert!(charged_rpcs(&b_rc, "shared") > b_shared, "closing keyspace A stopped charging keyspace B");
}

/// Whether `explain analyze` of a point read in `session` reports the
/// statement's RU (Go registers `ruRuntimeStats` unless the domain's
/// `GetRUVersion` is v2).
fn explain_analyze_reports_ru(session: &mut Session) -> bool {
    for sql in ["use test", "create table if not exists ru_t (id int primary key)", "insert ignore into ru_t values (1)"] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    row_text(session.run("explain analyze select * from ru_t where id = 1"))
        .iter()
        .flatten()
        .any(|cell| cell.contains("RU:"))
}

/// Go `Domain.GetRUVersion`: PD's controller config may give each keyspace
/// its own RU version (`ru-version-policy` overrides by keyspace ID), and a
/// statement reports by its own keyspace's (design §6.2). Here one config
/// fans out to both controllers: A keeps v1 and B takes v2, so A's EXPLAIN
/// ANALYZE shows the statement RU and B's does not, whichever keyspace
/// opened last, and still after A closes.
#[test]
fn each_keyspace_statement_reads_its_own_ru_version() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    use tikv_client::pd_resource_group::controller as rmclient;
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), true);
    let switch_was_on = tikv_client::resource_control_enabled();
    tikv_client::enable_resource_control();
    struct RestoreSwitch(bool);
    impl Drop for RestoreSwitch {
        fn drop(&mut self) {
            if !self.0 {
                tikv_client::disable_resource_control();
            }
        }
    }
    let _switch = RestoreSwitch(switch_was_on);

    let a = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let mut config = rmclient::default_config();
    config.base_config.ru_version_policy = Some(rmclient::RUVersionPolicy {
        default: rmclient::RU_VERSION_V1,
        overrides: [(keyspace_codec(&b).keyspace_id(), rmclient::RU_VERSION_V2)].into_iter().collect(),
    });
    for store in [&a, &b] {
        store.resource_groups_controller().update_ru_version_from_config(&config);
    }
    assert_eq!(a.resource_groups_controller().get_ru_version(), rmclient::RU_VERSION_V1);
    assert_eq!(b.resource_groups_controller().get_ru_version(), rmclient::RU_VERSION_V2);

    let mut a_session = a.new_session().unwrap();
    let mut b_session = b.new_session().unwrap();
    assert!(explain_analyze_reports_ru(&mut a_session), "keyspace A (RU v1) reports no statement RU");
    assert!(!explain_analyze_reports_ru(&mut b_session), "keyspace B (RU v2) reports the statement RU");

    drop(a_session);
    drop(a);
    assert!(!explain_analyze_reports_ru(&mut b_session), "closing keyspace A changed keyspace B's RU version");
}

/// PD's balance-range scheduler and its regions, which every keyspace
/// reaches: one list of jobs, whose unfinished aliases differ, and one
/// answer per key range it knows.
#[derive(Default)]
struct SharedPdScheduler {
    jobs: tidb_goruntime::sync::Mutex<Vec<serde_json::Value>>,
    distributions: tidb_goruntime::sync::Mutex<Vec<(Vec<u8>, Vec<u8>, u64)>>,
}

impl tidb_domain_infosync::pd_http::PdHttpClient for SharedPdScheduler {
    fn get_region_distribution_by_key_range(
        &self,
        range: &tikv_client::pd_http::KeyRange,
        _engine: &str,
    ) -> Result<tikv_client::pd_http::RegionDistributions, String> {
        let known = self.distributions.lock().unwrap();
        let (_, _, store_id) = known
            .iter()
            .find(|(start, end, _)| *start == range.start_key && *end == range.end_key)
            .ok_or_else(|| format!("no keyspace's table has the range {range:?}"))?;
        Ok(tikv_client::pd_http::RegionDistributions {
            region_distributions: vec![tikv_client::pd_http::RegionDistribution {
                store_id: *store_id,
                engine_type: "tikv".to_owned(),
                ..Default::default()
            }],
        })
    }

    fn get_scheduler_config(&self, _name: &str) -> Result<serde_json::Value, String> {
        Ok(self.jobs.lock().unwrap().clone().into())
    }

    fn create_scheduler_with_input(
        &self,
        _name: &str,
        input: &mut std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<(), String> {
        let mut jobs = self.jobs.lock().unwrap();
        if jobs.iter().any(|job| job["alias"] == input["alias"] && job["status"] != "cancelled") {
            return Err("the alias has an unfinished job".to_owned());
        }
        let mut job = serde_json::json!({ "job-id": jobs.len() + 1, "status": "pending" });
        for (key, value) in input.iter() {
            job[key.as_str()] = value.clone();
        }
        jobs.push(job);
        Ok(())
    }

    fn cancel_scheduler_job(&self, _name: &str, job_id: u64) -> Result<(), String> {
        let mut jobs = self.jobs.lock().unwrap();
        let job = jobs.iter_mut().find(|job| job["job-id"] == job_id).ok_or("no such job")?;
        job["status"] = "cancelled".into();
        Ok(())
    }
}

/// Two keyspaces distribute the same table name with the same table ID at
/// once: PD gets each keyspace's own key range, and each keyspace lists and
/// cancels only its own jobs and reads only its own regions' distribution
/// (design §6.2).
#[test]
fn two_keyspaces_distribute_their_own_tables() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let stores = ["ks_a", "ks_b"].map(|keyspace| MockStoreDomain::create_for_keyspace(keyspace).unwrap());
    tidb_keyspace::set_multi_keyspace_mode(true);
    let pd = std::sync::Arc::new(SharedPdScheduler::default());
    let mut sessions = Vec::new();
    for store in &stores {
        store.info_syncer().init_pd_http_cli(Some(pd.clone()));
        let mut session = store.new_session().unwrap();
        for sql in ["use test", "create table t (a int)"] {
            session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        }
        sessions.push(session);
    }
    let table_id = physical_id(&mut sessions[0], "t", None);
    assert_eq!(physical_id(&mut sessions[1], "t", None), table_id, "the table IDs collide");
    let ranges = stores.each_ref().map(|store| {
        keyspace_codec(store).encode_region_range(
            &tidb_tablecodec::table_key::gen_table_prefix(table_id),
            &tidb_tablecodec::table_key::gen_table_prefix(table_id + 1),
        )
    });
    assert_ne!(ranges[0], ranges[1]);

    let distribute = "distribute table t rule = 'leader-scatter' engine = 'tikv'";
    assert_eq!(row_text(sessions[0].run(distribute)), [["1"]]);
    assert_eq!(row_text(sessions[1].run(distribute)), [["2"]]);
    for (job, (start, end)) in pd.jobs.lock().unwrap().iter().zip(&ranges) {
        let (start, end) = tikv_client::pd_http::KeyRange::new(start.clone(), end.clone()).escape_as_utf8_str();
        assert_eq!((job["start-key"].as_str(), job["end-key"].as_str()), (Some(&*start), Some(&*end)));
    }
    // An alias still allows one unfinished job in its own keyspace.
    let again = refusal(&mut sessions[0], distribute).expect("a second unfinished job");
    assert!(again.1.contains("unfinished"), "{again:?}");

    let jobs = |session: &mut Session| -> Vec<Vec<String>> {
        let rows = row_text(session.run("show distribution jobs"));
        rows.into_iter().map(|row| [0, 1, 2, 6].map(|column| row[column].clone()).to_vec()).collect()
    };
    assert_eq!(jobs(&mut sessions[0]), [["1", "test", "t", "pending"]]);
    assert_eq!(jobs(&mut sessions[1]), [["2", "test", "t", "pending"]]);
    assert!(row_text(sessions[0].run("show distribution job 2")).is_empty());

    // One keyspace cannot cancel the other's job.
    assert!(refusal(&mut sessions[0], "cancel distribution job 2").is_some());
    assert_eq!(jobs(&mut sessions[1])[0][3], "pending");
    assert_eq!(refusal(&mut sessions[1], "cancel distribution job 2"), None);
    assert_eq!(jobs(&mut sessions[1])[0][3], "cancelled");
    assert_eq!(jobs(&mut sessions[0])[0][3], "pending");

    *pd.distributions.lock().unwrap() =
        ranges.iter().zip([4, 5]).map(|((start, end), store)| (start.clone(), end.clone(), store)).collect();
    for (session, store_id) in sessions.iter_mut().zip(["4", "5"]) {
        let rows = row_text(session.run("show table t distributions"));
        assert_eq!((rows.len(), &rows[0][1][..]), (1, store_id));
    }
}

/// An unqualified `TiDB_GLOBAL` bundle a Go or older node left in PD (Go
/// keys range bundles without a keyspace; its empty bounds cover every
/// keyspace's keys) through the upgrade to keyspace-qualified placement, on a
/// single-keyspace and on a multi-keyspace node (design §6.2): SHOW
/// PLACEMENT lists it as the legacy global range, its policy cannot be
/// dropped, and a keyspace's `ALTER RANGE global` (to a policy or back to
/// default) writes only its own qualified bundle and leaves it. Once the
/// operator removes it from PD, the policy is free. Before, the qualified
/// lookups missed it: SHOW listed nothing and the policy could be dropped
/// while PD still placed every keyspace by it.
#[test]
fn an_unqualified_global_bundle_stays_visible_and_in_use_until_the_operator_removes_it() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Keyspace-qualified placement is next-generation only.
        return;
    }
    for multi_keyspace in [false, true] {
        let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), multi_keyspace);
        let store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
        let pd = std::sync::Arc::new(tidb_domain_infosync::placement_manager::MockPlacementManager::default());
        store.info_syncer().init_placement_manager(Some(pd.clone()));
        let mut session = store.new_session().unwrap();
        session.run("create placement policy p1 followers = 1").unwrap();
        session.run("create placement policy p2 followers = 2").unwrap();
        // What the node before the upgrade put for `ALTER RANGE global
        // PLACEMENT POLICY p1`.
        let settings = tidb_model::placement::PlacementSettings { followers: 1, ..Default::default() };
        let mut legacy = tidb_placement::new_bundle_from_options(Some(&settings)).unwrap();
        legacy.rebuild_for_range(tidb_placement::KEY_RANGE_GLOBAL, "p1");
        assert!(legacy.rules.iter().all(|rule| rule.start_key_hex.is_empty() && rule.end_key_hex.is_empty()));
        tidb_domain_infosync::placement_manager::PlacementManager::put_rule_bundles(&*pd, &[legacy]).unwrap();

        let legacy_row = || ["RANGE TiDB_GLOBAL (legacy, every keyspace)".to_owned(), "FOLLOWERS=1".to_owned()];
        let ranges = |session: &mut tidb_session::Session| {
            row_text(session.run("show placement"))
                .into_iter()
                .filter(|row| row[0].starts_with("RANGE"))
                .map(|row| [row[0].clone(), row[1].clone()])
                .collect::<Vec<_>>()
        };
        assert_eq!(ranges(&mut session), [legacy_row()], "multi_keyspace={multi_keyspace}");
        let (code, message) = refusal(&mut session, "drop placement policy p1").expect("the legacy bundle uses p1");
        assert_eq!(code, 8241, "{message}");
        // The keyspace's own global placement, and its reset, leave it.
        for sql in ["alter range global placement policy p2", "alter range global placement policy default"] {
            assert_eq!(refusal(&mut session, sql), None, "{sql}");
        }
        assert_eq!(ranges(&mut session), [legacy_row()]);
        assert!(refusal(&mut session, "drop placement policy p1").is_some());

        // The operator's cutover: PD drops the unqualified group.
        tidb_domain_infosync::placement_manager::PlacementManager::put_rule_bundles(
            &*pd,
            &[tidb_placement::Bundle { id: tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL.to_owned(), ..Default::default() }],
        )
        .unwrap();
        assert!(ranges(&mut session).is_empty());
        for sql in ["drop placement policy p1", "drop placement policy p2"] {
            assert_eq!(refusal(&mut session, sql), None, "{sql}");
        }
    }
}

/// Runs the jobs as goroutines of one worker and waits for them. They take
/// turns on its thread, as the connections a node places on one worker do.
fn on_one_worker(jobs: Vec<Box<dyn FnOnce() + Send>>) {
    tidb_goruntime::proc::spawn(1 << 20, move || {
        let goroutines: Vec<_> = jobs
            .into_iter()
            .map(|job| tidb_goruntime::proc::spawn_local(tidb_worker_stack::SQL_WORKER_STACK_BYTES, job).unwrap())
            .collect();
        for goroutine in goroutines {
            if let Err(panic) = goroutine.join() {
                std::panic::resume_unwind(panic);
            }
        }
    })
    .unwrap()
    .join()
    .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// The tenant scopes a connection enters (the keyspace's global variables,
/// its info syncer, the log tenant) are the goroutine's, not its worker
/// thread's: while one tenant's connection waits inside its scopes, another
/// tenant's runs on the same thread, enters its own, and leaves them in any
/// order.
#[test]
fn tenants_on_one_worker_keep_their_own_scopes() {
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::Arc;

    let jobs = ["ks_a", "ks_b", "ks_c"]
        .into_iter()
        .enumerate()
        .map(|(index, keyspace)| -> Box<dyn FnOnce() + Send> {
            Box::new(move || {
                let mark = 100 + index as i32;
                let vardef = Arc::new(tidb_vardef::snapshot::VardefSnapshot::per_keyspace());
                vardef.ddl_reorg_batch_size().store(mark, SeqCst);
                let syncer = Arc::new(tidb_domain_infosync::info_syncer::InfoSyncer::default());
                let check = |when: &str| {
                    assert_eq!(
                        tidb_vardef::snapshot::current().ddl_reorg_batch_size().load(SeqCst),
                        mark,
                        "{keyspace} read another keyspace's variables {when}"
                    );
                    assert!(
                        Arc::ptr_eq(&tidb_domain_infosync::info_syncer::get(), &syncer),
                        "{keyspace} read another keyspace's info syncer {when}"
                    );
                    assert_eq!(
                        tidb_logutil::current_tenant().as_deref(),
                        Some(keyspace),
                        "{keyspace} logs as another keyspace {when}"
                    );
                };
                {
                    let _log = tidb_logutil::enter_tenant(keyspace);
                    let _vardef = tidb_vardef::snapshot::enter(Arc::clone(&vardef));
                    let _syncer = tidb_domain_infosync::info_syncer::enter(Arc::clone(&syncer));
                    check("on entering");
                    // The first to enter leaves first, so the others' scopes
                    // outlive one entered before them.
                    for _ in 0..=index {
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
                        check("after a wait");
                    }
                }
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(100));
                assert!(tidb_vardef::snapshot::entered().is_none(), "{keyspace} left a snapshot entered");
                assert_eq!(tidb_logutil::current_tenant(), None, "{keyspace} left a log tenant entered");
            })
        })
        .collect();
    on_one_worker(jobs);
}

/// Two tenants' sessions run statements in turns on one worker: a
/// statement that waits half-way, while the other tenant's statements run,
/// still reads its own keyspace's PD managers afterwards.
#[test]
fn tenants_statements_on_one_worker_read_their_own_keyspace() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let jobs = [("ks_a", "merge_option=deny"), ("ks_b", "merge_option=allow")]
        .into_iter()
        .map(|(keyspace, rule)| -> Box<dyn FnOnce() + Send> {
            let store = MockStoreDomain::create_for_keyspace(keyspace).unwrap();
            let mut session = store.new_session().unwrap();
            for sql in [
                "use test".to_owned(),
                "create table t (a int primary key)".to_owned(),
                "insert into t values (1)".to_owned(),
                format!("alter table t attributes = '{rule}'"),
            ] {
                session.run(&sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
            }
            drop(session);
            Box::new(move || {
                let mut session = store.new_session().unwrap();
                session.run("use test").unwrap();
                // The subquery runs while the statement is planned, so the
                // attributes are read after the wait.
                let sql = "select attributes from information_schema.attributes \
                           where id like '%schema/test/t' and (select sleep(0.05) from t) = 0";
                for round in 0..5 {
                    assert_eq!(row_text(session.run(sql)), [[format!("\"{rule}\"")]], "{keyspace}, round {round}");
                }
            })
        })
        .collect();
    on_one_worker(jobs);
}

/// `SLEEP` suspends the connection, not its worker: another tenant's
/// statements on the same worker run meanwhile.
#[test]
fn a_tenants_sleep_leaves_the_worker_to_the_others() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let a_store = MockStoreDomain::create_for_keyspace("ks_a").unwrap();
    let b_store = MockStoreDomain::create_for_keyspace("ks_b").unwrap();
    let answered = Arc::new(AtomicUsize::new(0));
    let during_sleep = Arc::clone(&answered);
    on_one_worker(vec![
        Box::new(move || {
            let mut a = a_store.new_session().unwrap();
            let before = during_sleep.load(SeqCst);
            a.run("select sleep(1)").unwrap();
            assert!(during_sleep.load(SeqCst) >= before + 10, "ks_a's SLEEP held up ks_b's statements");
        }),
        Box::new(move || {
            let mut b = b_store.new_session().unwrap();
            for _ in 0..20 {
                b.run("select 1").unwrap();
                answered.fetch_add(1, SeqCst);
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
            }
        }),
    ]);
}

/// Waits until `condition` holds.
fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !condition() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    }
}

/// `tidb_stats_cache_mem_quota` is the process's: a new quota holds for the
/// statistics cache of every open keyspace, not only of the first.
#[test]
fn the_statistics_cache_quota_holds_for_every_keyspace() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    let tenants = [("ks_a", open("ks_a")), ("ks_b", open("ks_b"))];
    let mut ids = Vec::new();
    // Their statistics are far more than the quota below.
    let insert = format!("insert into t values {}", (0..1000).map(|a| format!("({a})")).collect::<Vec<_>>().join(", "));
    for (keyspace, store) in &tenants {
        let mut session = store.new_session().unwrap();
        for sql in [
            "use test",
            "create table t (a int, key i (a))",
            &insert,
            "analyze table t all columns",
            "set tidb_stats_load_sync_wait = 10000",
            "explain select * from t where a = 1",
        ] {
            session.run(sql).unwrap_or_else(|error| panic!("{keyspace}: {sql}: {error:?}"));
        }
        ids.push(physical_id(&mut session, "t", None));
    }
    // Whether the cache of the keyspace has the statistics of its index.
    let has_index = |tenant: usize| {
        let snapshot = tenants[tenant].1.factory().stats().load();
        let table = snapshot.get(&ids[tenant]).and_then(|state| state.loaded());
        table.is_some_and(|table| {
            table.hist_coll.get_index(1).is_some_and(|index| index.stats_loaded_status.is_full_load())
        })
    };
    for tenant in 0..2 {
        eventually("the statistics are not loaded", || has_index(tenant));
    }
    let mut session = tenants[0].1.new_session().unwrap();
    session.run("set global tidb_stats_cache_mem_quota = 1000").unwrap();
    for (tenant, (keyspace, store)) in tenants.iter().enumerate() {
        eventually(&format!("{keyspace} keeps more than the quota"), || {
            // The domain's memory tick.
            store.factory().stats().trigger_evict();
            !has_index(tenant)
        });
    }
    session.run("set global tidb_stats_cache_mem_quota = default").unwrap();
}

/// CREATE TABLEs that wait together become one job by the
/// `tidb_enable_fast_create_table` of their own keyspace.
#[test]
fn each_keyspace_has_its_own_fast_create_table() {
    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    for (keyspace, setting) in [("ks_a", "off"), ("ks_b", "on")] {
        let store = open(keyspace);
        let mut session = store.new_session().unwrap();
        session.run(&format!("set global tidb_enable_fast_create_table = {setting}")).unwrap();
        let both_wait = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh", |ch| {
            let ch = ch.downcast_mut::<tidb_ddl::LimitJobCh>().expect("the submit channel");
            eventually("the second job never queued", || ch.len() == 1);
        });
        std::thread::scope(|scope| {
            for table in ["t1", "t2"] {
                let mut session = store.new_session().unwrap();
                scope.spawn(move || {
                    session.run(&format!("create table test.{table} (a int)")).unwrap();
                });
            }
        });
        drop(both_wait);
        let merged = row_text(session.run(
            "select count(*) from information_schema.ddl_jobs where job_type = 'create tables' and table_name like '%t1%'",
        ));
        assert_eq!(merged, [[if setting == "on" { "1" } else { "0" }]], "{keyspace}");
    }
}

/// A reorganization's batches keep the `tidb_txn_entry_size_limit` of their
/// own keyspace, as it is when each batch runs: also on the workers that
/// join when the running job gets more threads.
#[test]
fn each_keyspace_bounds_its_own_reorg_entries() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::sync::{Arc, Mutex};

    if !tidb_config_kerneltype::is_next_gen() {
        // Multi-keyspace serving is nextgen only.
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let open = |keyspace| tidb_session::domain::mock_store::MockTenant::open(keyspace, &system, None).unwrap();
    const LOW: usize = 100 << 10;
    const HIGH: usize = 8 << 20;
    // ks_a's limit falls while its job runs; ks_b's job starts after that.
    let tenants = [("ks_a", LOW, open("ks_a")), ("ks_b", HIGH, open("ks_b"))];
    let _node = SharedNode::start();
    // Nextgen takes a job's threads from the table's size, not the setting.
    let _one_worker = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", |meta| {
        meta.downcast_mut::<tidb_model::DDLReorgMeta>().expect("the reorg meta").set_concurrency(1);
    });
    for (keyspace, limit, store) in &tenants {
        let mut session = store.new_session().unwrap();
        for sql in [
            format!("set global tidb_txn_entry_size_limit = {HIGH}"),
            "create table test.t (id int primary key clustered, b varchar(10), pad longtext)".to_owned(),
            "split table test.t by (10), (20), (30)".to_owned(),
            format!("insert into test.t values (1, '1', ''), (11, '2', ''), (21, '3', ''), (31, '4', repeat('x', {}))", 2 * LOW),
        ] {
            session.run(&sql).unwrap_or_else(|error| panic!("{keyspace}: {sql}: {error:?}"));
        }
        // The threads that ran a batch; the first waits after its batch.
        let workers = Arc::new(Mutex::new(std::collections::HashSet::new()));
        let resized = Arc::new(AtomicBool::new(false));
        let (seen, go) = (Arc::clone(&workers), Arc::clone(&resized));
        let _batch = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/mockUpdateColumnWorkerStuck", move |_| {
            let first = {
                let mut seen = seen.lock().unwrap();
                seen.insert(std::thread::current().id());
                seen.len() == 1
            };
            if first {
                eventually("no second worker joined the job", || go.load(SeqCst));
            }
        });
        let result = std::thread::scope(|scope| {
            let mut ddl = store.new_session().unwrap();
            let ddl = scope.spawn(move || refusal(&mut ddl, "alter table test.t modify column b int"));
            eventually("the job ran no batch", || !workers.lock().unwrap().is_empty());
            assert_eq!(workers.lock().unwrap().len(), 1, "the job starts with one worker");
            session.run(&format!("set global tidb_txn_entry_size_limit = {limit}")).unwrap();
            let job = row_text(session.run("select job_id from information_schema.ddl_jobs where table_name = 't' and state = 'running'"));
            session.run(&format!("admin alter ddl jobs {} thread = 4", job[0][0])).unwrap();
            eventually("the job got no second worker", || workers.lock().unwrap().len() > 1);
            resized.store(true, SeqCst);
            ddl.join().unwrap()
        });
        if *limit == LOW {
            let (code, message) = result.expect("the last row is over ks_a's limit");
            assert_eq!(code, 8025, "{message}");
        } else {
            assert_eq!(result, None, "{keyspace}'s job is held to another limit");
        }
        assert_eq!(
            row_text(session.run("select id, b, length(pad) from test.t order by id")),
            [["1", "1", "0"], ["11", "2", "0"], ["21", "3", "0"], ["31", "4", "204800"]],
            "{keyspace}"
        );
    }
}

/// New global hooks must write to the issuing tenant, including when both
/// tenants have already finished bootstrap.
#[test]
fn affinity_and_auto_analyze_settings_belong_to_the_issuing_tenant() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_session::domain::mock_store::MockTenant;

    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set("ks_a", tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let a = MockTenant::open("ks_a", &system, None).unwrap();
    let b = MockTenant::open("ks_b", &system, None).unwrap();
    let _node = SharedNode::start();
    let mut sa = a.new_session().unwrap();
    let mut sb = b.new_session().unwrap();
    for (session, limit, dispatch) in [(&mut sa, 17001, "ON"), (&mut sb, 17002, "OFF")] {
        session.run(&format!("set global tidb_affinity_table_group_max_global_id = {limit}")).unwrap();
        session.run(&format!("set global tidb_enable_dist_task_auto_analyze = {dispatch}")).unwrap();
    }
    for (store, limit, dispatch) in [(&a, 17001, true), (&b, 17002, false)] {
        let vars = store.scope();
        assert_eq!(vars.affinity_table_group_max_global_id().load(SeqCst), limit);
        assert_eq!(vars.enable_dist_task_auto_analyze().load(SeqCst), dispatch);
    }
}

/// The queue is built once. Every event before initialization must see
/// the current setting of that queue's domain, including after SET GLOBAL.
#[test]
fn auto_analyze_gate_reads_each_global_change() {
    use std::time::Duration;
    use tidb_session::domain::mock_store::MockTenant;
    use tidb_stats_handle_autoanalyze_priorityqueue::DdlHandleError;

    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let a = MockTenant::open("ks_a", &system, None).unwrap();
    let b = MockTenant::open("ks_b", &system, None).unwrap();
    let _node = SharedNode::start();
    let mut sa = a.new_session().unwrap();
    let mut sb = b.new_session().unwrap();
    let qa = a.factory().auto_analyze_priority_queue(Duration::ZERO);
    let qb = b.factory().auto_analyze_priority_queue(Duration::ZERO);
    let event = tidb_ddl_notifier::SchemaChangeEvent::new_flashback_cluster_event();
    for enabled in [false, true, false] {
        sa.run(&format!("set global tidb_enable_auto_analyze = {}", u8::from(enabled))).unwrap();
        sb.run(&format!("set global tidb_enable_auto_analyze = {}", u8::from(!enabled))).unwrap();
        for (queue, retry) in [(&qa, enabled), (&qb, !enabled)] {
            assert!(!queue.is_initialized());
            assert_eq!(queue.handle_ddl_event(&event).err(), retry.then_some(DdlHandleError::NotReadyRetryLater));
        }
    }
}

/// A multi-clause ALTER must reject ADD CHECK before it builds any job
/// when constraints are enabled. A different tenant can still disable them.
#[test]
fn multi_clause_check_uses_the_issuing_tenants_setting() {
    use tidb_session::domain::mock_store::MockTenant;

    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let a = MockTenant::open("ks_a", &system, None).unwrap();
    let b = MockTenant::open("ks_b", &system, None).unwrap();
    let _node = SharedNode::start();
    let mut sa = a.new_session().unwrap();
    let mut sb = b.new_session().unwrap();
    for session in [&mut sa, &mut sb] {
        session.run("create table test.t (a int)").unwrap();
    }
    sa.run("set global tidb_enable_check_constraint = on").unwrap();
    sb.run("set global tidb_enable_check_constraint = off").unwrap();
    let sql = "alter table test.t add column b int, add constraint positive_a check (a > 0)";
    let (_, message) = refusal(&mut sa, sql).expect("enabled CHECK must reject the entire ALTER");
    assert!(message.contains("Unsupported multi schema change"), "{message}");
    sa.run("alter table test.t add column b int").unwrap();
    sb.run(sql).unwrap();
    sb.run("select b from test.t").unwrap();
}

/// A new tenant initializes its own store without publishing its default
/// over the schema cache size selected by the process's configured keyspace.
#[test]
fn opening_a_tenant_preserves_the_process_schema_cache_size() {
    use std::sync::atomic::Ordering;
    use tidb_session::domain::mock_store::MockTenant;

    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _modes = ProcessModes::set(tidb_keyspace::SYSTEM, tidb_config_deploymode::get(), false);
    struct Restore(u64, String);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::SCHEMA_CACHE_SIZE.store(self.0, Ordering::Release);
            *tidb_vardef::SCHEMA_CACHE_SIZE_ORIGIN_TEXT.lock().unwrap() = std::mem::take(&mut self.1);
        }
    }
    let _restore = Restore(
        tidb_vardef::SCHEMA_CACHE_SIZE.load(Ordering::Acquire),
        tidb_vardef::SCHEMA_CACHE_SIZE_ORIGIN_TEXT.lock().unwrap().clone(),
    );
    let system = MockStoreDomain::create_for_keyspace(tidb_keyspace::SYSTEM).unwrap();
    let mut session = system.new_session().unwrap();
    for (name, size) in [("ks_a", 0_u64), ("ks_b", 4 << 30)] {
        // A direct store changes only the atomic. A SYSTEM cache rebuild
        // can then restore its own setting, even without a tenant opening.
        session.run(&format!("set global tidb_schema_cache_size = {size}")).unwrap();
        system.factory().global_vars().rebuild_sys_var_cache().unwrap();
        assert_eq!(tidb_vardef::SCHEMA_CACHE_SIZE.load(Ordering::Acquire), size, "SYSTEM reload");
        let _tenant = MockTenant::open(name, &system, None).unwrap();
        assert_eq!(tidb_vardef::SCHEMA_CACHE_SIZE.load(Ordering::Acquire), size, "opening {name}");
    }
}
