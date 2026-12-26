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

//! Go's resource groups end to end on one store: the DDL
//! (`ddl/resource_group.go`), `information_schema.RESOURCE_GROUPS`
//! (`setDataFromResourceGroups`), `SET RESOURCE GROUP`, and the account's
//! `RESOURCE GROUP` with the login that applies it (`simple.go`, `Auth`).
//! A fresh store has resource control ON (Go's default, published by the
//! sysvar-cache rebuild at bootstrap) without any `SET GLOBAL`.

use tidb_privilege;
use crate::tests_support::{bootstrap_session, row_text, session_as};
use crate::Session;

fn error(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).expect_err(sql).to_mysql_error();
    (error.code, error.message)
}

fn run(session: &mut Session, sql: &str) {
    session
        .run(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

#[test]
fn resource_groups_follow_go() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut session = bootstrap_session(&privs);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    let groups = "select * from information_schema.resource_groups order by name";
    assert_eq!(
        row_text(session.run(groups)),
        [[
            "default",
            "UNLIMITED",
            "MEDIUM",
            "UNLIMITED",
            "NULL",
            "NULL"
        ]]
    );

    run(&mut session, "create resource group rg1 ru_per_sec = 100");
    run(
        &mut session,
        "create resource group rg2 ru_per_sec = 200 priority = high burstable = moderated \
         query_limit = (exec_elapsed = '15s' action = kill watch = exact duration = '10m')",
    );
    assert_eq!(
        row_text(session.run(groups)),
        [
            vec![
                "default",
                "UNLIMITED",
                "MEDIUM",
                "UNLIMITED",
                "NULL",
                "NULL"
            ],
            vec!["rg1", "100", "MEDIUM", "OFF", "NULL", "NULL"],
            vec![
                "rg2",
                "200",
                "HIGH",
                "MODERATED",
                "EXEC_ELAPSED='15s', ACTION=KILL, WATCH=EXACT DURATION='10m0s'",
                "NULL"
            ],
        ]
    );
    assert_eq!(
        error(&mut session, "create resource group rg1 ru_per_sec = 1"),
        (8248, "Resource group 'rg1' already exists".to_owned())
    );
    run(
        &mut session,
        "create resource group if not exists rg1 ru_per_sec = 1",
    );
    assert_eq!(
        error(&mut session, "drop resource group default"),
        (1105, "can't drop reserved resource group".to_owned())
    );
    assert_eq!(
        error(
            &mut session,
            "alter resource group rg1 background = (task_types = 'stats')"
        )
        .1,
        "unsupported operation. Currently, only the default resource group support change \
         background settings"
    );
    assert_eq!(
        error(
            &mut session,
            "alter resource group default background = (task_types = 'nosuch')"
        ),
        (8255, "Unknown background task name 'nosuch'".to_owned())
    );
    assert_eq!(
        error(
            &mut session,
            "alter resource group rg1 query_limit = (action = kill)"
        )
        .1,
        "please set at least one field(exec_elapsed_time_ms, processed_keys, ru)"
    );

    assert_eq!(
        error(&mut session, "set resource group nosuch"),
        (8249, "Unknown resource group 'nosuch'".to_owned())
    );
    run(&mut session, "set resource group rg1");
    assert_eq!(
        row_text(session.run("select current_resource_group()")),
        [["rg1"]]
    );
    run(&mut session, "set resource group ``");

    // An account's group, recorded in User_attributes and applied at login.
    run(&mut session, "create user u1");
    run(&mut session, "alter user u1 resource group rg1");
    assert_eq!(
        row_text(session.run("select user_attributes from mysql.user where user = 'u1'")),
        [[r#"{"resource_group": "rg1"}"#]]
    );
    run(&mut session, "create role r1");
    assert_eq!(
        error(&mut session, "alter user r1 resource group rg1"),
        (8257, "Cannot set resource group for a role".to_owned())
    );
    assert_eq!(
        error(&mut session, "create user u2 resource group nosuch"),
        (8249, "Unknown resource group 'nosuch'".to_owned())
    );
    let mut login = session_as(&privs, crate::SharedCatalog::clone(&session.catalog), "u1", "%");
    assert_eq!(
        row_text(login.run("select current_resource_group()")),
        [["rg1"]]
    );

    assert_eq!(
        error(&mut session, "drop resource group rg1"),
        (
            1105,
            "user [u1] depends on the resource group to drop".to_owned()
        )
    );
    run(&mut session, "drop resource group rg2");
    run(&mut session, "drop resource group if exists rg2");
}

#[path = "tests_resource_group_multi_keyspace.rs"]
mod multi_keyspace;

/// Go master `TestSessionFallsBackFromDroppedResourceGroup` (#72794), on
/// the in-process tier, whose sessions each hold their own catalog: the
/// mid-transaction case, which needs Go's latest-schema read, runs on a node
/// session instead.
#[test]
fn session_falls_back_from_dropped_resource_group() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut root = bootstrap_session(&privs);
    root.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    for sql in [
        "use test",
        "create table t (id int primary key)",
        "create resource group rg1 ru_per_sec=1000",
        "create resource group rg2 ru_per_sec=1000",
        "create user u1 resource group rg1",
        "grant all on test.* to u1",
    ] {
        run(&mut root, sql);
    }
    let group = |session: &mut Session| row_text(session.run("select current_resource_group()"));
    let warnings = |session: &mut Session| row_text(session.run("show warnings"));

    // "A session logged in before its user moves to another group falls back
    // to the user's current group once the old group is dropped."
    let mut tk = session_as(&privs, root.shared_catalog(), "u1", "%");
    assert_eq!(group(&mut tk), [["rg1"]]);
    run(&mut root, "alter user u1 resource group rg2");
    assert_eq!(group(&mut tk), [["rg1"]]);
    run(&mut root, "drop resource group rg1");
    assert_eq!(group(&mut tk), [["rg2"]]);
    assert_eq!(
        warnings(&mut tk),
        [["Warning", "1105", "resource group rg1 no longer exists, the session now uses resource group rg2"]]
    );
    assert_eq!(group(&mut tk), [["rg2"]]);
    assert!(warnings(&mut tk).is_empty());

    // "A group set by SET RESOURCE GROUP falls back to default when the user
    // has no group." (The mid-transaction half runs on a node session:
    // `a_transaction_moves_off_a_dropped_resource_group_as_go`.)
    run(&mut root, "create resource group rg3 ru_per_sec=1000");
    let mut tk2 = session_as(&privs, root.shared_catalog(), "root", "%");
    run(&mut tk2, "set resource group rg3");
    run(&mut root, "drop resource group rg3");
    assert_eq!(group(&mut tk2), [["default"]]);

    // "A group dropped and created again before the next statement is kept."
    run(&mut root, "create resource group rg4 ru_per_sec=1000");
    let mut tk3 = session_as(&privs, root.shared_catalog(), "root", "%");
    run(&mut tk3, "set resource group rg4");
    run(&mut root, "drop resource group rg4");
    run(&mut root, "create resource group rg4 ru_per_sec=2000");
    assert_eq!(group(&mut tk3), [["rg4"]]);
    assert!(warnings(&mut tk3).is_empty());
}

/// The session's goroutine runs each statement at its resource group's
/// `PRIORITY` (its tidb_goruntime scheduling class); internal SQL runs Low.
#[test]
fn a_statement_runs_its_goroutine_at_its_resource_groups_priority() {
    use tidb_goruntime::proc::Priority;
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut session = bootstrap_session(&privs);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    run(&mut session, "create resource group rg_high ru_per_sec = 100 priority = high");
    run(&mut session, "create resource group rg_low ru_per_sec = 100 priority = low");
    let mut classes = Vec::new();
    for group in ["rg_high", "rg_low", "default"] {
        run(&mut session, &format!("set resource group {group}"));
        run(&mut session, "select 1");
        classes.push(session.statement_goroutine_priority());
    }
    assert_eq!(classes, [Priority::High, Priority::Low, Priority::Normal]);
    // The answer is kept per schema version: a group whose PRIORITY changes
    // is read again, and so is the same name after a drop and a create.
    run(&mut session, "set resource group rg_high");
    run(&mut session, "select 1");
    assert_eq!(session.statement_goroutine_priority(), Priority::High);
    run(&mut session, "alter resource group rg_high priority = low");
    run(&mut session, "select 1");
    assert_eq!(session.statement_goroutine_priority(), Priority::Low, "an altered group is read again");
    run(&mut session, "alter resource group rg_high priority = medium");
    run(&mut session, "select 1");
    assert_eq!(session.statement_goroutine_priority(), Priority::Normal);
    run(&mut session, "set resource group default");
    session.vars.restricted_sql = true;
    assert_eq!(session.statement_goroutine_priority(), Priority::Low);
    session.vars.restricted_sql = false;
}
