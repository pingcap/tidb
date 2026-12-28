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

//! Go master `pkg/planner/core/casetest/maskingpolicy/restrict_test.go`
//! (gomaster 77d801c00b). The first three of its tests live in
//! `masking_policy_projection.rs`.

use super::table_mode::refusal;
use super::*;

const MASKED_COLUMN_DENIED: &str = "8278|";
const NOT_PRESERVED: &str = "masking policy cannot be preserved through ";

/// The rows of `sql`, a row per line; a statement that fails names itself.
fn text(session: &mut Session, sql: &str) -> Vec<String> {
    let rows = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rows(session, sql)))
        .unwrap_or_else(|panic| {
            let message = panic
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                .unwrap_or_default();
            panic!("{sql}: {message}")
        });
    displayed(rows).into_iter().map(|row| row.join(" ")).collect()
}

fn run(session: &mut Session, sql: &str) {
    assert_eq!(refusal(session, sql), None, "{sql}");
}

fn refused(session: &mut Session, sql: &str) -> String {
    refusal(session, sql).unwrap_or_else(|| panic!("{sql} ran"))
}

fn denied(session: &mut Session, sql: &str) {
    let error = refused(session, sql);
    assert!(error.starts_with(MASKED_COLUMN_DENIED), "{sql}: {error}");
}

fn refused_with(session: &mut Session, sql: &str, expected: &str) {
    let error = refused(session, sql);
    assert!(error.contains(expected), "{sql}: {error}");
}

fn last_plan_from_cache(session: &mut Session) -> String {
    text(session, "select @@last_plan_from_cache").remove(0)
}

/// A session of `user`@`host`, whose password is `pw`.
pub(super) fn login_at(
    stack: &UnistoreClusterStack,
    users: &ConfiguredUserStore,
    user: &str,
    host: &str,
    connection_id: u64,
) -> Session {
    let identity = users
        .authenticate_native(
            user,
            host,
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("{user}@{host} logs in"));
    let mut session = stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity_from(connection_id, identity, host))
        .unwrap();
    rows(&mut session, "USE test");
    session
}

/// A session of `user` with no current database.
pub(super) fn login_without_database(
    stack: &UnistoreClusterStack,
    users: &ConfiguredUserStore,
    user: &str,
    connection_id: u64,
) -> Session {
    let identity = users
        .authenticate_native(
            user,
            "127.0.0.1",
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("{user} logs in"));
    stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(connection_id, identity))
        .unwrap()
}

fn login(stack: &UnistoreClusterStack, users: &ConfiguredUserStore, user: &str, connection_id: u64) -> Session {
    login_at(stack, users, user, "127.0.0.1", connection_id)
}

fn root_session(stack: &UnistoreClusterStack, connection_id: u64) -> Session {
    let mut root = stack.factory.open_session(session_context(connection_id)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    root
}

/// Go `TestMaskingPolicyUpdateDerivedTableRestrictions`.
#[test]
fn masking_policy_update_derived_table_restrictions() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table update_source(c varchar(20))");
    run(&mut root, "create table update_target(c varchar(20))");
    run(&mut root, "insert into update_source values ('secret')");
    run(&mut root, "insert into update_target values ('unchanged')");
    run(
        &mut root,
        "create masking policy p on update_source(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select)",
    );
    run(&mut root, "create user derived_update_user identified by 'pw'");
    run(&mut root, "grant select,update on test.* to derived_update_user");
    let mut user = login(&stack, &users, "derived_update_user", 2132);
    for sql in [
        "update update_target join (select c from update_source) s on true set update_target.c=s.c",
        "with s as (select c from update_source) update update_target join s on true set update_target.c=s.c",
    ] {
        denied(&mut user, sql);
        assert_eq!(text(&mut root, "select c from update_target"), ["unchanged"]);
    }
    run(&mut user, "update update_target set c=concat(c,'!')");
    run(&mut root, "update update_target join (select c from update_source) s on true set update_target.c=s.c");
    assert_eq!(text(&mut root, "select c from update_target"), ["secret"]);
}

/// Go `TestMaskingPolicyRestrictionSourceBindings`.
#[test]
fn masking_policy_restriction_source_bindings() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = root_session(&stack, 2131);
    run(&mut tk, "create database source_db");
    run(&mut tk, "create table protected(c varchar(20))");
    run(&mut tk, "create table source_db.protected(c varchar(20))");
    run(&mut tk, "create table plain(c varchar(20))");
    run(&mut tk, "create table binding_dst(c varchar(20))");
    run(&mut tk, "insert into source_db.protected values ('public')");
    run(&mut tk, "insert into plain values ('plain')");
    run(&mut tk, "create masking policy p on protected(c) as mask_full(c) restrict on (insert_into_select)");
    run(&mut tk, "insert into binding_dst with x as (select c from source_db.protected) select c from x");
    run(&mut tk, "insert into binding_dst select protected.c from (select 'constant' as c from plain) protected");
    assert_eq!(text(&mut tk, "select c from binding_dst order by c"), ["constant", "public"]);
    run(&mut tk, "create masking policy p on source_db.protected(c) as mask_full(c) restrict on (insert_into_select)");
    denied(&mut tk, "insert into binding_dst with x as (select c from source_db.protected) select c from x");
    denied(&mut tk, "insert into binding_dst select p.c from (select c from source_db.protected) p");
}

/// Go `TestMaskingPolicyRestrictOnInsertSelectStar`.
#[test]
fn masking_policy_restrict_on_insert_select_star() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(
        &mut root,
        "create table payment_details (id int primary key, customer_id int, card_no varchar(20), expiry_date date)",
    );
    run(&mut root, "insert into payment_details values (1, 1, '23233438477283', '2030-05-06')");
    run(
        &mut root,
        "create masking policy p_pan_mask on payment_details(card_no) as \
         case when current_user() = 'root@%' then card_no else mask_partial(card_no, 6, 4, '*') end enable",
    );
    run(&mut root, "alter table payment_details modify masking policy p_pan_mask set restrict on (insert_into_select)");
    run(&mut root, "create table payment_details_copy like payment_details");
    run(&mut root, "create user if not exists 'u_star'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert on test.* to 'u_star'@'%'");
    let mut user = login(&stack, &users, "u_star", 2132);
    denied(&mut user, "insert into payment_details_copy select * from payment_details");
}

/// Go `TestMaskingPolicyRestrictRequiresIdentity`.
#[test]
fn masking_policy_restrict_requires_identity() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create user 'u_restrict'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to 'u_restrict'@'%'");
    let mut user = login(&stack, &users, "u_restrict", 2132);
    let cases = [
        ("decimal(10,2)", "123.45", "mask_full(c)"),
        ("float", "123.45", "mask_full(c)"),
        ("double", "123.45", "mask_full(c)"),
        ("varchar(64)", "'secret'", "case when c like 'TIDB_MASKING_SENTINEL_%' then c else mask_full(c) end"),
    ];
    for (i, (tp, value, masked)) in cases.into_iter().enumerate() {
        let (src, dst) = (format!("restrict_src_{i}"), format!("restrict_dst_{i}"));
        run(&mut root, &format!("create table {src}(c {tp})"));
        run(&mut root, &format!("create table {dst}(c {tp})"));
        run(&mut root, &format!("insert into {src} values ({value})"));
        run(
            &mut root,
            &format!(
                "create masking policy p on {src}(c) as case when current_user() = 'root@%' then c else {masked} end \
                 restrict on (insert_into_select, update_select, delete_select) enable"
            ),
        );
        denied(&mut user, &format!("insert into {dst} select c from {src}"));
        denied(&mut user, &format!("update {dst} set c = (select c from {src} limit 1)"));
        denied(&mut user, &format!("delete from {dst} where c = (select c from {src} limit 1)"));
        run(&mut root, &format!("insert into {dst} select c from {src}"));
    }
}

/// Go `TestMaskingPolicyRestrictRoleBranches`. Go's instance-cache context
/// key is the global `tidb_enable_instance_plan_cache` here.
#[test]
fn masking_policy_restrict_role_branches() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create user restrict_role_user identified by 'pw'");
        run(&mut root, "create role restrict_unmask_role");
        run(&mut root, "grant restrict_unmask_role to restrict_role_user");
        run(&mut root, "grant select,insert,update,delete on test.* to restrict_role_user");
        run(&mut root, "create table test.role_src(c varchar(20))");
        run(&mut root, "create table test.role_dst(c varchar(20))");
        run(&mut root, "insert into test.role_src values ('secret')");
        run(
            &mut root,
            "create masking policy p on test.role_src(c) as case when current_role() != 'NONE' then c else mask_full(c) end \
             restrict on (insert_into_select,update_select,delete_select)",
        );
        let mut user = login(&stack, &users, "restrict_role_user", 2132);
        run(&mut user, "set tidb_enable_plan_cache_for_subquery=1");
        for sql in [
            "insert into test.role_dst select c from test.role_src",
            "update test.role_dst set c=c where c in (select c from test.role_src)",
            "delete from test.role_dst where c in (select c from test.role_src)",
        ] {
            run(&mut user, "set role all");
            run(&mut user, &format!("prepare st from '{sql}'"));
            for _ in 0..2 {
                run(&mut user, "execute st");
            }
            assert_eq!(last_plan_from_cache(&mut user), "1", "instance={instance} {sql}");
            run(&mut user, "set role none");
            refused_with(&mut user, "execute st", "Access to masked column");
            run(&mut user, "set role all");
            run(&mut user, "execute st");
            assert_eq!(last_plan_from_cache(&mut user), "1", "instance={instance} {sql}");
            run(&mut user, "deallocate prepare st");
        }
    }
}

/// Go `TestMaskingPolicyRestrictInstancePlanCache`, without its
/// `PlanCacheKeyTestClone` hook (that the plan was looked up in the other
/// session's cache before the check).
#[test]
fn masking_policy_restrict_instance_plan_cache() {
    for prepared in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, "set global tidb_enable_instance_plan_cache=1");
        run(&mut root, "create user 'restrict_host_user'@'%' identified by 'pw'");
        run(&mut root, "create role restrict_host_role");
        run(&mut root, "grant restrict_host_role to 'restrict_host_user'@'%'");
        run(&mut root, "grant select,insert on test.* to 'restrict_host_user'@'%'");
        run(&mut root, "create table test.host_src(c varchar(64))");
        run(&mut root, "create table test.host_dst(c varchar(64))");
        run(&mut root, "insert into test.host_src values ('secret')");
        run(
            &mut root,
            "create masking policy p on test.host_src(c) as case when user()='restrict_host_user@192.0.2.1' or current_role()!='NONE' \
             then c else mask_full(c) end restrict on (insert_into_select)",
        );
        let sql = "insert into test.host_dst select c from test.host_src";
        for (session_idx, host) in ["192.0.2.1", "192.0.2.2", "192.0.2.1"].into_iter().enumerate() {
            let mut tk = login_at(&stack, &users, "restrict_host_user", host, 2132 + session_idx as u64);
            let mut execute_sql = sql;
            run(&mut tk, "set role all");
            if prepared {
                run(&mut tk, &format!("prepare st from '{sql}'"));
                execute_sql = "execute st";
            } else {
                run(&mut tk, "set tidb_enable_non_prepared_plan_cache=1");
                run(&mut tk, "set tidb_enable_non_prepared_plan_cache_for_dml=1");
                if session_idx == 1 {
                    // Go: "Build the session-local statement descriptor before
                    // revoking access."
                    run(&mut tk, execute_sql);
                    assert_eq!(last_plan_from_cache(&mut tk), "1", "prepared={prepared}");
                }
            }
            run(&mut tk, "set role none");
            if session_idx == 1 {
                refused_with(&mut tk, execute_sql, "Access to masked column");
                continue;
            }
            for _ in 0..2 {
                run(&mut tk, execute_sql);
            }
            assert_eq!(last_plan_from_cache(&mut tk), "1", "prepared={prepared} session {session_idx}");
        }
        let expected = if prepared { 4 } else { 5 };
        assert_eq!(text(&mut root, "select c from test.host_dst"), vec!["secret"; expected]);
    }
}

/// Go `TestMaskingPolicyRestrictAggregateSources`.
#[test]
fn masking_policy_restrict_aggregate_sources() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table src_agg(c varchar(20))");
    run(&mut root, "create table dst_agg(c varchar(20))");
    run(&mut root, "insert into src_agg values ('secret')");
    run(&mut root, "insert into dst_agg values ('secret')");
    run(
        &mut root,
        "create masking policy p on src_agg(c) as case when current_user()='root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select)",
    );
    run(&mut root, "create user aggregate_user identified by 'pw'");
    run(&mut root, "grant select,insert,update,delete on test.* to aggregate_user");
    let mut user = login(&stack, &users, "aggregate_user", 2132);
    for agg in ["max", "min"] {
        for sql in [
            format!("delete from dst_agg where c = (select {agg}(c) from src_agg)"),
            format!("update dst_agg set c=c where c = (select {agg}(c) from src_agg)"),
            format!("insert into dst_agg select {agg}(c) from src_agg"),
        ] {
            denied(&mut user, &sql);
        }
    }
    run(&mut root, "delete from dst_agg where c = (select max(c) from src_agg)");
    assert_eq!(text(&mut root, "select count(*) from dst_agg"), ["0"]);
}

/// Go `TestMaskingPolicyRestrictUsesScanSource`.
#[test]
fn masking_policy_restrict_uses_scan_source() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = root_session(&stack, 2131);
    run(&mut tk, "create database restrict_archive");
    run(&mut tk, "create database restrict_app");
    run(&mut tk, "use restrict_app");
    run(&mut tk, "create table restrict_archive.items(c varchar(20))");
    run(&mut tk, "create table items(c varchar(20))");
    run(&mut tk, "create table plain(c varchar(20))");
    run(&mut tk, "create table dst(c varchar(20))");
    run(&mut tk, "insert into restrict_archive.items values ('public')");
    run(&mut tk, "insert into items values ('secret')");
    run(&mut tk, "insert into plain values ('public')");
    run(&mut tk, "create masking policy p on items(c) as 'X' restrict on (insert_into_select)");
    run(&mut tk, "create view v_items as select c from items");
    // Go: "Names that match the protected table without reading it are not
    // restricted."
    for source in [
        "with x as (select c from restrict_archive.items) select c from x",
        "with x as (select c from restrict_archive.items) select c from x union all select c from x",
        "select c from restrict_archive.items",
        "select c from (select c from restrict_archive.items) d",
        "select items.c from (select 'public' as c from plain) as items",
        "select c from (select 'public' as c from plain) as items",
        "select items.c from (select c from plain) as items",
        "select items.c from plain as items",
        "with items as (select c from plain) select c from items",
    ] {
        run(&mut tk, &format!("insert into dst {source}"));
    }
    assert_eq!(text(&mut tk, "select distinct c from dst"), ["public"]);
    // Go: "Reads of the protected column stay restricted under any name."
    for source in [
        "select c from items",
        "select plain.c from items as plain",
        "select c from restrict_app.items",
        "with x as (select c from items) select c from x",
        "with x as (select c from items) select c from x union all select c from x",
        "with plain as (select concat(c, '') as c from items) select c from plain",
        "select d.v from (select concat(c, '!') as v from items) d",
        "select c from v_items",
        "select max(c) from items",
        "select l.c from items l join plain r using (c)",
        "select r.c from plain l natural join items r",
        "select c from items union all select c from items",
        "select c from items group by c with rollup",
    ] {
        denied(&mut tk, &format!("insert into dst {source}"));
    }
    run(&mut tk, "create temporary table items(c varchar(20))");
    run(&mut tk, "insert into dst select c from items");
    denied(&mut tk, "insert into dst select c from v_items");
}

/// Go `TestMaskingPolicyRestrictTightenedAfterPrepare`.
#[test]
fn masking_policy_restrict_tightened_after_prepare() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table src_tighten(id int primary key, c varchar(20))");
    run(&mut root, "create table dst_tighten(id int primary key, c varchar(20))");
    run(&mut root, "insert into src_tighten values (1, 'secret')");
    run(&mut root, "insert into dst_tighten values (1, 'old'), (2, 'secret')");
    run(
        &mut root,
        "create masking policy p_tighten on src_tighten(c) as \
         case when current_user() = 'root@%' then c else mask_full(c) end restrict on none enable",
    );
    run(&mut root, "create user 'u_tighten'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to 'u_tighten'@'%'");
    let mut connection_id = 2140;
    for (restrict_on, sql, cacheable) in [
        ("insert_into_select", "insert into dst_tighten select id + 10, c from src_tighten", true),
        // Go: "Keep the scalar form as an uncacheable control; the JOIN form
        // must hit."
        ("update_select", "update dst_tighten set c = (select c from src_tighten where id = 1) where id = 1", false),
        ("update_select", "update dst_tighten d join (select id,c from src_tighten) s on d.id=s.id set d.c=s.c", true),
        ("delete_select", "delete from dst_tighten where c in (select c from src_tighten)", true),
    ] {
        for plan_cache in ["1", "0"] {
            run(&mut root, "alter table src_tighten modify masking policy p_tighten set restrict on none");
            connection_id += 1;
            let mut user = login(&stack, &users, "u_tighten", connection_id);
            run(&mut user, &format!("set tidb_enable_prepared_plan_cache = {plan_cache}"));
            run(&mut user, "begin");
            run(&mut user, &format!("prepare st from '{sql}'"));
            run(&mut user, "execute st");
            run(&mut user, "rollback");
            run(&mut user, "begin");
            run(&mut user, "execute st");
            let cache_hit = last_plan_from_cache(&mut user);
            run(&mut user, "rollback");
            let expected_hit = if cacheable { plan_cache } else { "0" };
            assert_eq!(cache_hit, expected_hit, "{sql} plan_cache={plan_cache}");
            // Go: "A statement prepared while the operation was permitted must
            // observe a restriction added afterwards."
            run(
                &mut root,
                &format!("alter table src_tighten modify masking policy p_tighten set restrict on ({restrict_on})"),
            );
            let before = text(&mut root, "select * from dst_tighten order by id");
            denied(&mut user, "execute st");
            denied(&mut user, sql);
            assert_eq!(text(&mut root, "select * from dst_tighten order by id"), before, "{sql}");
        }
    }
}

/// Go `TestMaskingPolicyUpdateRestrictOnDirtyAndCachedTable`.
#[test]
fn masking_policy_update_restrict_on_dirty_and_cached_table() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create user union_scan_user identified by 'pw'");
    run(&mut root, "grant select,insert,update on test.* to union_scan_user");
    for table in ["t_dirty_update", "t_cached_update"] {
        run(&mut root, &format!("create table {table}(id int primary key, c varchar(20), n varchar(20))"));
        run(&mut root, &format!("insert into {table} values (1,'secret','x')"));
        run(
            &mut root,
            &format!(
                "create masking policy p on {table}(c) as case when current_user()='root@%' then c else mask_full(c) end \
                 restrict on (update_select)"
            ),
        );
    }
    run(&mut root, "alter table t_cached_update cache");
    let mut user = login(&stack, &users, "union_scan_user", 2132);
    let update = |table: &str| format!("update {table} set n = 'y' where c = 'secret'");
    // Go: "A plain target-table read keeps ordinary UPDATE semantics. That
    // must not depend on the table being read through a union scan, as a
    // table that is dirty in the transaction or cached is."
    run(&mut user, &update("t_dirty_update"));
    run(&mut user, "begin");
    run(&mut user, "insert into t_dirty_update values (2,'other','x')");
    run(&mut user, &update("t_dirty_update"));
    run(&mut user, "rollback");
    for _ in 0..3 {
        assert_eq!(text(&mut user, "select id from t_cached_update"), ["1"]);
    }
    run(&mut user, &update("t_cached_update"));
    // Go: "A derived table over the same dirty table is still a SELECT
    // source."
    run(&mut user, "begin");
    run(&mut user, "insert into t_dirty_update values (3,'other','x')");
    denied(
        &mut user,
        "update t_cached_update d join (select id, c from t_dirty_update) s on d.id = s.id set d.n = s.c",
    );
    run(&mut user, "rollback");
}

/// Go `TestMaskingPolicyDeleteRestrictOnFromSources`.
#[test]
fn masking_policy_delete_restrict_on_from_sources() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table delete_src(c varchar(20))");
    run(&mut root, "create table delete_dst(c varchar(20))");
    run(&mut root, "insert into delete_src values ('secret')");
    run(&mut root, "insert into delete_dst values ('secret')");
    run(&mut root, "create view delete_view as select c from delete_src");
    run(
        &mut root,
        "create masking policy p on delete_src(c) as case when current_user()='root@%' then c else mask_full(c) end \
         restrict on (delete_select)",
    );
    run(&mut root, "create user delete_source_user identified by 'pw'");
    run(&mut root, "grant select,delete on test.* to delete_source_user");
    let mut user = login(&stack, &users, "delete_source_user", 2132);
    for sql in [
        "delete d from delete_dst d join (select c from delete_src) s on d.c=s.c",
        "delete d from delete_dst d join delete_view s on d.c=s.c",
        "with s as (select c from delete_src) delete d from delete_dst d join s on d.c=s.c",
        "with s as (select c from delete_src union all select c from delete_src) delete d from delete_dst d join s on d.c=s.c",
    ] {
        denied(&mut user, sql);
        assert_eq!(text(&mut root, "select * from delete_dst"), ["secret"]);
        run(&mut root, "begin");
        run(&mut root, sql);
        assert!(text(&mut root, "select * from delete_dst").is_empty(), "{sql}");
        run(&mut root, "rollback");
    }
    run(&mut user, "delete d from delete_dst d join (select 'secret' as c from delete_src) s on d.c=s.c");
    assert!(text(&mut root, "select * from delete_dst").is_empty());
    run(&mut user, "delete from delete_src where c='secret'");
}

/// Go `TestMaskingPolicyScalarSemiJoinLineage`.
#[test]
fn masking_policy_scalar_semi_join_lineage() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = root_session(&stack, 2131);
    run(&mut tk, "create table semi_source(c varchar(20))");
    run(&mut tk, "insert into semi_source values('secret')");
    run(&mut tk, "create table semi_target(v int)");
    run(&mut tk, "create masking policy p on semi_source(c) as mask_full(c) restrict on(insert_into_select)");
    for (i, expr) in ["c in(select 'secret')", "c not in(select 'secret')", "c=any(select 'secret')"]
        .into_iter()
        .enumerate()
    {
        denied(&mut tk, &format!("insert into semi_target select {expr} from semi_source"));
        refused_with(&mut tk, &format!("select {expr} from semi_source"), "masking policy cannot be preserved");
        let expected: Vec<String> = if i == 1 { vec![] } else { vec!["1".into()] };
        assert_eq!(text(&mut tk, &format!("select 1 from semi_source where {expr}")), expected, "{expr}");
    }
    assert!(text(&mut tk, "select * from semi_target").is_empty());
    run(&mut tk, "alter table semi_source disable masking policy p");
    run(&mut tk, "insert into semi_target select c in(select 'secret') from semi_source");
    assert_eq!(text(&mut tk, "select * from semi_target"), ["1"]);
}

/// Go `TestMaskingPolicyRestrictOnJoinOnSubquery`.
#[test]
fn masking_policy_restrict_on_join_on_subquery() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table on_src(c varchar(20))");
    run(&mut root, "create table on_dst(c varchar(20), n int)");
    run(&mut root, "create table on_dummy(id int)");
    run(&mut root, "insert into on_src values ('secret')");
    run(&mut root, "insert into on_dst values ('secret', 0)");
    run(&mut root, "insert into on_dummy values (1)");
    run(
        &mut root,
        "create masking policy p on on_src(c) as case when current_user()='root@%' then c else mask_full(c) end \
         restrict on (update_select, delete_select)",
    );
    run(&mut root, "create user join_on_user identified by 'pw'");
    run(&mut root, "grant select,update,delete on test.* to join_on_user");
    let mut user = login(&stack, &users, "join_on_user", 2132);
    // Go: "Uncorrelated subqueries are evaluated while the ON clause is
    // rewritten; correlated ones are not supported there and must not leak
    // either."
    let subqueries = [
        "d.c = (select max(c) from on_src)",
        "d.c = (select min(c) from on_src)",
        "d.c = (select (select max(c) from on_src))",
        "d.c in (select c from on_src)",
        "d.c in (select s.c from on_src s where s.c = d.c)",
        "d.c = (select max(s.c) from on_src s where s.c = d.c)",
    ];
    let mut updates: Vec<String> = subqueries
        .iter()
        .map(|cond| format!("update on_dst d join on_dummy x on {cond} set d.n = 1"))
        .collect();
    let mut deletes: Vec<String> = subqueries
        .iter()
        .map(|cond| format!("delete d from on_dst d join on_dummy x on {cond}"))
        .collect();
    // Go: "The other clauses of a write statement that can run a subquery."
    updates.push("update on_dst d set d.n = 1 where d.c = (select max(c) from on_src)".into());
    updates.push("update on_dst d set d.n = 1 order by d.c = (select max(c) from on_src) limit 1".into());
    deletes.push("delete from on_dst where c = (select max(c) from on_src)".into());
    deletes.push("delete from on_dst order by c = (select max(c) from on_src) limit 1".into());
    // Go: "A restricted statement is denied before it runs. An unrestricted
    // one either runs or, for an unsupported form, fails for that other
    // reason."
    let check = |user: &mut Session, root: &mut Session, sqls: &[String], denied: bool| {
        for sql in sqls {
            let error = refusal(user, sql);
            if denied {
                let error = error.unwrap_or_else(|| panic!("{sql} ran"));
                assert!(error.contains("Access to masked column"), "{sql}: {error}");
                assert_eq!(text(root, "select * from on_dst"), ["secret 0"], "{sql}");
                continue;
            }
            if let Some(error) = error {
                assert!(error.contains("ON condition doesn't support subqueries yet"), "{sql}: {error}");
            }
            run(root, "delete from on_dst");
            run(root, "insert into on_dst values ('secret', 0)");
        }
    };
    check(&mut user, &mut root, &updates, true);
    check(&mut user, &mut root, &deletes, true);
    // Go: "A user the policy does not mask is not restricted."
    run(&mut root, &updates[0]);
    assert_eq!(text(&mut root, "select * from on_dst"), ["secret 1"]);
    run(&mut root, "update on_dst set n = 0");
    // Go: "Each option restricts only its own statement type."
    run(&mut root, "alter table on_src modify masking policy p set restrict on (update_select)");
    check(&mut user, &mut root, &updates, true);
    check(&mut user, &mut root, &deletes, false);
    run(&mut root, "alter table on_src modify masking policy p set restrict on (delete_select)");
    check(&mut user, &mut root, &deletes, true);
    check(&mut user, &mut root, &updates, false);
    // Go: "A disabled policy restricts nothing."
    run(&mut root, "alter table on_src modify masking policy p set restrict on (update_select, delete_select)");
    run(&mut root, "alter table on_src disable masking policy p");
    run(&mut user, "update on_dst d join on_dummy x on d.c = (select max(c) from on_src) set d.n = 1");
    assert_eq!(text(&mut root, "select * from on_dst"), ["secret 1"]);
    run(&mut user, "delete d from on_dst d join on_dummy x on d.c = (select max(c) from on_src)");
    assert!(text(&mut root, "select * from on_dst").is_empty());
}

/// Go `TestMaskingPolicySequenceStateWrite`.
#[test]
fn masking_policy_sequence_state_write() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table seq_src(n bigint, plain bigint)");
    run(&mut root, "insert into seq_src values (424242, 200)");
    run(
        &mut root,
        "create masking policy p on seq_src(n) as case when current_user() = 'root@%' then n else mask_null(n) end enable",
    );
    run(&mut root, "create user seq_reader identified by 'pw'");
    run(&mut root, "grant select on test.seq_src to seq_reader");
    let mut user = login(&stack, &users, "seq_reader", 2132);
    run(&mut user, "set session tidb_enable_non_prepared_plan_cache = off");
    let setval = "masking policy cannot be preserved through SETVAL";

    for restrict in ["none", "(insert_into_select, update_select, delete_select, ctas)"] {
        run(&mut root, &format!("alter table seq_src modify masking policy p set restrict on {restrict}"));
        run(&mut root, "create sequence mask_seq start with 1 increment by 1 nocache nocycle");
        run(&mut root, "grant insert on test.mask_seq to seq_reader");
        assert_eq!(text(&mut user, "select n from seq_src"), ["NULL"]);
        // Go: "Generic function calls accept expressions for both sequence
        // arguments."
        for (i, sql) in [
            "select 1 from seq_src where `setval`('test.mask_seq', n) > 0",
            "select 1 from seq_src where `SETVAL`('test.mask_seq', n + 1) > 0",
            "select 1 from seq_src order by `setval`('test.mask_seq', n)",
            "select 1 from (select n from seq_src) d where `setval`('test.mask_seq', d.n) > 0",
            "select 1 from seq_src where `setval`(cast(n as char), 1) > 0",
        ]
        .into_iter()
        .enumerate()
        {
            refused_with(&mut user, sql, setval);
            // Go: "Rejection must precede any sequence update. Only this
            // NEXTVAL advances it."
            assert_eq!(text(&mut user, "select nextval(mask_seq)"), [(i + 1).to_string()], "{sql}");
        }
        // Go: "Constants and unprotected columns still work with only INSERT
        // on the sequence."
        assert_eq!(text(&mut user, "select setval(mask_seq, 100)"), ["100"]);
        assert_eq!(text(&mut user, "select nextval(mask_seq)"), ["101"]);
        assert_eq!(text(&mut user, "select 1 from seq_src where `setval`('test.mask_seq', plain) > 0"), ["1"]);
        assert_eq!(text(&mut user, "select nextval(mask_seq)"), ["201"]);
        // Go: "A policy-exempt session and a disabled policy preserve
        // ordinary writes."
        assert_eq!(text(&mut root, "select 1 from seq_src where `setval`('test.mask_seq', n) > 0"), ["1"]);
        assert_eq!(text(&mut user, "select nextval(mask_seq)"), ["424243"]);
        run(&mut root, "alter table seq_src disable masking policy p");
        assert_eq!(text(&mut user, "select 1 from seq_src where `setval`('test.mask_seq', n + 10) > 0"), ["1"]);
        assert_eq!(text(&mut user, "select nextval(mask_seq)"), ["424253"]);
        run(&mut root, "alter table seq_src enable masking policy p");
        run(&mut root, "drop sequence mask_seq");
    }

    // Go: "Reusing a plan built while the policy exempts the session must not
    // skip the state-write check after its roles change."
    run(&mut root, "create sequence mask_seq start with 1 increment by 1 nocache nocycle");
    run(&mut root, "grant insert on test.mask_seq to seq_reader");
    run(&mut root, "create role seq_unmask");
    run(&mut root, "grant seq_unmask to seq_reader");
    run(
        &mut root,
        "alter table seq_src modify masking policy p set expression = case when current_role() != 'NONE' then n else mask_null(n) end",
    );
    for non_prepared in [false, true] {
        run(&mut user, &format!("set session tidb_enable_non_prepared_plan_cache = {non_prepared}"));
        run(&mut user, "set role all");
        let mut sql = "select 1 from seq_src where `setval`('test.mask_seq', n) > 0";
        if !non_prepared {
            run(&mut user, "prepare seq_write from 'select 1 from seq_src where `setval`(''test.mask_seq'', n) > 0'");
            sql = "execute seq_write";
        }
        for _ in 0..2 {
            run(&mut user, sql);
        }
        run(&mut user, "set role none");
        refused_with(&mut user, sql, setval);
    }

    // Go: "View definitions are absent from the outer prepared AST. Their
    // SETVAL calls must still prevent caching, including through another
    // view."
    run(&mut root, "grant seq_unmask to root");
    run(&mut root, "set role all");
    run(&mut root, "create view seq_write_view as select 1 as v from seq_src where `setval`('test.mask_seq', n) > 0");
    run(&mut root, "create view seq_write_nested as select * from seq_write_view");
    run(&mut root, "create view seq_plain_view as select 1 as v from seq_src where `setval`('test.mask_seq', plain) > 0");
    run(&mut root, "create view seq_const_view as select setval(mask_seq, 100) as v");
    run(&mut root, "create view seq_read_view as select plain from seq_src");
    for view in ["seq_write_view", "seq_write_nested", "seq_plain_view", "seq_const_view", "seq_read_view"] {
        run(&mut root, &format!("grant select on test.{view} to seq_reader"));
    }
    run(&mut user, "set session tidb_enable_prepared_plan_cache = on");
    let mut protected_value = 500_000;
    for instance in [false, true] {
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        for force in ["OFF", "ON"] {
            run(&mut user, &format!("set session tidb_opt_fix_control = '49736:{force}'"));
            for (sql, in_view) in [
                ("select 1 from seq_src where `setval`('test.mask_seq', n) > 0", false),
                ("select * from seq_write_view", true),
                ("select * from seq_write_nested", true),
            ] {
                protected_value += 100;
                run(&mut root, &format!("update seq_src set n = {protected_value}"));
                run(&mut user, "set role all");
                run(&mut user, &format!("prepare seq_view_write from '{}'", sql.replace('\'', "''")));
                for _ in 0..2 {
                    run(&mut user, "execute seq_view_write");
                }
                assert_eq!(last_plan_from_cache(&mut user), "0", "{sql} instance={instance} force={force}");
                assert_eq!(text(&mut root, "select nextval(mask_seq)"), [(protected_value + 1).to_string()]);
                // Go: "Change the source value so an unchecked write would
                // advance the sequence. Rejection must leave it at the
                // preceding NEXTVAL."
                run(&mut root, &format!("update seq_src set n = {}", protected_value + 10));
                run(&mut user, "set role none");
                let error = refused(&mut user, "execute seq_view_write");
                if in_view {
                    // Go `plannererrors.ErrViewInvalid`.
                    assert!(error.starts_with("1356|"), "{sql}: {error}");
                } else {
                    assert!(error.contains(setval), "{sql}: {error}");
                }
                assert_eq!(text(&mut root, "select nextval(mask_seq)"), [(protected_value + 2).to_string()]);
                run(&mut user, "deallocate prepare seq_view_write");
            }
            // Go: "Constants and unprotected values stay usable without
            // caching. An ordinary view remains a positive control for cache
            // hits."
            for (view, from_cache) in [("seq_plain_view", "0"), ("seq_const_view", "0"), ("seq_read_view", "1")] {
                run(&mut user, &format!("prepare seq_view_read from 'select * from {view}'"));
                for _ in 0..2 {
                    run(&mut user, "execute seq_view_read");
                }
                assert_eq!(last_plan_from_cache(&mut user), from_cache, "{view} instance={instance} force={force}");
                run(&mut user, "deallocate prepare seq_view_read");
            }
        }
    }
}

/// Go `TestMaskingPolicyUserVarAssignment`.
#[test]
fn masking_policy_user_var_assignment() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table uv_src(id int primary key, c varchar(20), n bigint)");
    run(&mut root, "insert into uv_src values (1, 'secret', 424242)");
    run(&mut root, "create table uv_pub(id int primary key, v varchar(20))");
    run(&mut root, "insert into uv_pub values (1, 'pub')");
    run(&mut root, "create view uv_view as select id, c from uv_src");
    run(
        &mut root,
        "create masking policy p on uv_src(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable",
    );
    run(
        &mut root,
        "create masking policy pn on uv_src(n) as case when current_user() = 'root@%' then n else 0 end enable",
    );
    run(&mut root, "create user uv_select identified by 'pw'");
    run(&mut root, "grant select on test.* to uv_select");
    run(&mut root, "create user uv_dml identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to uv_dml");
    let mut user = login(&stack, &users, "uv_select", 2132);
    let mut dml = login(&stack, &users, "uv_dml", 2133);

    let selects = [
        "select 1 from uv_src where length(@leak := c) > 0",
        "select 1 from uv_src where id = 1 and length(@leak := c) > 0",
        "select 1 from uv_src where (@leak := substr(c, 1, 3)) is not null",
        "select 1 from uv_src where (@leak := (@x := c)) is not null",
        "select 1 from uv_src a join uv_pub b on (@leak := a.c) is not null",
        "select 1 from uv_pub b left join uv_src a on (@leak := a.c) is not null",
        "select 1 from uv_src join uv_pub using (id) where (@leak := c) is not null",
        "select 1 from uv_src group by id having (@leak := max(c)) is not null",
        "select 1 from uv_src having (@leak := group_concat(c)) is not null",
        "select 1 from uv_src group by (@leak := c)",
        "select 1 from uv_src order by (@leak := c)",
        "select row_number() over (partition by (@leak := c)) from uv_src",
        "select row_number() over (order by (@leak := c)) from uv_src",
        "select 1 from dual where exists (select 1 from uv_src where (@leak := c) is not null)",
        "select 1 from dual where (select count(*) from uv_src where (@leak := c) is not null) > 0",
        "select 1 from uv_pub where 1 in (select id from uv_src where (@leak := c) is not null)",
        "select 1 from uv_src where (select @leak := uv_src.c) is not null",
        "select 1 from uv_src where exists (select 1 from uv_pub where (@leak := uv_src.c) is not null)",
        "with x as (select c from uv_src) select 1 from x where (@leak := c) is not null",
        "with x as (select c from uv_src where (@leak := c) is not null) select 1 from x",
        "select 1 from (select c from uv_src where (@leak := c) is not null) d",
        "select 1 from (select concat(c, '') d from uv_src) x where (@leak := d) is not null",
        "select 1 from (select c from uv_src union all select v from uv_pub) d where (@leak := c) is not null",
        "select 1 from (select max(c) over () m from uv_src) d where (@leak := m) is not null",
        "select 1 from (select @leak := c as x from uv_src) d",
        "select 1 from uv_view where (@leak := c) is not null",
        "select 1 from uv_pub union all select 1 from uv_src where (@leak := c) is not null",
        "do (select 1 from uv_src where (@leak := c) is not null)",
        "prepare st from 'select 1 from uv_src where length(@leak := c) > 0'",
        "explain analyze select 1 from uv_src where length(@leak := c) > 0",
        "select 1 from uv_src where setvar('leak', c) is not null",
        "select 1 from uv_src where last_insert_id(n) > 0",
        "select 1 from uv_src order by last_insert_id(n)",
        "select last_insert_id(n) from uv_src",
        // Go: "The result field itself was already rejected."
        "select @leak := c from uv_src",
        "select count(@leak := c) from uv_src",
    ];
    let dmls = [
        "update uv_src set n = n where (@leak := c) is not null",
        "update uv_src set n = n + 0 * length(@leak := c)",
        "update uv_pub set v = 'pub' where exists (select 1 from uv_src where (@leak := c) is not null)",
        "update uv_pub, uv_src set uv_pub.v = 'pub' where (@leak := uv_src.c) is not null",
        "delete from uv_src where (@leak := c) = 'nomatch'",
        "delete uv_pub from uv_pub, uv_src where (@leak := uv_src.c) = 'nomatch'",
        "insert into uv_pub select 5, 'x' from uv_src where (@leak := c) = 'nomatch'",
        "replace into uv_pub select 5, 'x' from uv_src where (@leak := c) = 'nomatch'",
        "insert into uv_src(id) values (1) on duplicate key update n = n + 0 * length(@leak := c)",
        "insert into uv_src(id) values (1) on duplicate key update n = last_insert_id(n)",
    ];
    let rejected = |tk: &mut Session, sqls: &[&str], restricted: bool| {
        for sql in sqls {
            run(tk, "set @leak = null, @x = null");
            run(tk, "select last_insert_id(1)");
            let error = refused(tk, sql);
            if !restricted {
                // Go: "RESTRICT ON may deny the statement first."
                assert!(error.contains(NOT_PRESERVED), "{sql}: {error}");
            }
            assert_eq!(text(tk, "select @leak, @x, last_insert_id()"), ["NULL NULL 1"], "{sql}");
        }
    };
    for restrict in ["none", "(insert_into_select, update_select, delete_select)"] {
        run(&mut root, &format!("alter table uv_src modify masking policy p set restrict on {restrict}"));
        run(&mut root, &format!("alter table uv_src modify masking policy pn set restrict on {restrict}"));
        rejected(&mut user, &selects, false);
        rejected(&mut dml, &dmls, restrict != "none");
        refused_with(&mut user, selects[0], &format!("{NOT_PRESERVED}user variable assignment"));
        refused_with(
            &mut user,
            "select 1 from uv_src where last_insert_id(n) > 0",
            &format!("{NOT_PRESERVED}LAST_INSERT_ID"),
        );
        // Go: "An assigned scalar subquery is a stored value and masks its
        // own result."
        for sql in [
            "select 1 from uv_pub where (@leak := (select max(c) from uv_src)) is not null",
            "select 1 from uv_pub where (@leak := (select c from uv_src where uv_src.id = uv_pub.id)) is not null",
            "select 1 from uv_pub group by (@leak := (select max(c) from uv_src))",
            "select @leak := (select c from uv_src where id = 1)",
        ] {
            run(&mut user, "set @leak = null");
            run(&mut user, sql);
            assert_eq!(text(&mut user, "select @leak"), ["XXXXXX"], "{sql}");
        }
        assert_eq!(
            text(&mut user, "select 1 from uv_pub where last_insert_id((select max(n) from uv_src)) >= 0"),
            ["1"]
        );
        // Go: "Master evaluates LAST_INSERT_ID(0) here, as it does for a
        // constant scalar subquery without policies."
        assert_eq!(text(&mut user, "select last_insert_id()"), ["0"]);
        // Go: "Assignments that read no masked column are unaffected."
        assert_eq!(text(&mut user, "select 1 from uv_src where (@leak := id + 1) is not null"), ["1"]);
        assert_eq!(text(&mut user, "select @leak"), ["2"]);
        assert_eq!(text(&mut user, "select 1 from uv_pub join uv_src using (id) where (@leak := v) is not null"), ["1"]);
        assert_eq!(text(&mut user, "select @leak"), ["pub"]);
        assert_eq!(text(&mut user, "select @leak := v, last_insert_id(uv_pub.id + 6) from uv_pub"), ["pub 7"]);
        assert_eq!(text(&mut user, "select last_insert_id()"), ["7"]);
        // Go: "A session the policy does not mask keeps its behavior."
        assert_eq!(
            text(&mut root, "select 1 from uv_src where length(@leak := c) > 0 and last_insert_id(n) > 0"),
            ["1"]
        );
        assert_eq!(text(&mut root, "select @leak, last_insert_id()"), ["secret 424242"]);
        run(&mut root, "update uv_src set n = n where (@leak := concat(c, '!')) is not null");
        assert_eq!(text(&mut root, "select @leak"), ["secret!"]);
        refused_with(&mut root, "select @leak := c from uv_src", &format!("{NOT_PRESERVED}mutable expression"));
    }
    // Go: "A disabled policy does not reject the assignment, and enabling it
    // again applies to a statement prepared while it was disabled."
    run(&mut root, "alter table uv_src disable masking policy p");
    run(&mut user, "prepare st from 'select 1 from uv_src where length(@leak := c) > 0'");
    for _ in 0..2 {
        assert_eq!(text(&mut user, "execute st"), ["1"]);
        assert_eq!(text(&mut user, "select @leak"), ["secret"]);
    }
    assert_eq!(text(&mut user, "select @leak := c from uv_src"), ["secret"]);
    run(&mut root, "alter table uv_src enable masking policy p");
    run(&mut user, "set @leak = null");
    refused_with(&mut user, "execute st", &format!("{NOT_PRESERVED}user variable assignment"));
    assert_eq!(text(&mut user, "select @leak"), ["NULL"]);
}

/// Go `TestMaskingPolicyUserVarSetVarFunction`.
#[test]
fn masking_policy_user_var_set_var_function() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table sv_src(id int primary key, c varchar(20), k varchar(20))");
    run(&mut root, "insert into sv_src values (1, 'secret', 'pub')");
    run(
        &mut root,
        "create masking policy p on sv_src(c) as case when current_role() != 'NONE' then c else mask_full(c) end enable",
    );
    run(&mut root, "create role sv_unmask");
    run(&mut root, "create user sv_user identified by 'pw'");
    run(&mut root, "create user sv_other identified by 'pw'");
    run(&mut root, "grant select on test.* to sv_user, sv_other");
    run(&mut root, "grant sv_unmask to sv_user");
    let mut user = login(&stack, &users, "sv_user", 2132);
    let mut other = login(&stack, &users, "sv_other", 2133);

    // Go: "SETVAR keeps both its name and its value in the session."
    let setvar = "masking policy cannot be preserved through SETVAR";
    for sql in [
        "select 1 from sv_src where setvar(c, 1) is not null",
        "select 1 from sv_src where setvar(concat('k', c), 1) is not null",
        "select 1 from sv_src where setvar('x', c) is not null",
        "select setvar(c, 1) from sv_src",
        "select setvar(concat('k', c), 1) from sv_src",
        "select setvar('x', c) from sv_src",
        "select 1 from (select setvar(c, 1) from sv_src) d",
        "select 1 from (select setvar('x', c) from sv_src) d",
        "select 1 from (select c from sv_src) d where setvar(d.c, 1) is not null",
        "select 1 from sv_src order by setvar(c, 1)",
    ] {
        refused_with(&mut user, sql, setvar);
    }
    assert_eq!(text(&mut user, "select @secret, @ksecret, @x"), ["NULL NULL NULL"]);
    // Go: "GETVAR only reads a variable; a masked column in its name is not
    // rejected."
    assert_eq!(text(&mut user, "select 1 from sv_src where getvar(c) is null"), ["1"]);
    // Go: "Constant names and names from unprotected columns still work."
    assert_eq!(
        text(
            &mut user,
            "select setvar('x', id + 1), setvar(k, 2), setvar(concat('k', k), 3) from sv_src where setvar('y', k) is not null"
        ),
        ["2 2 3"]
    );
    assert_eq!(text(&mut user, "select @x, @pub, @kpub, @y"), ["2 2 3 pub"]);
    assert_eq!(text(&mut user, "select 1 from (select setvar(k, 4) from sv_src) d"), ["1"]);
    assert_eq!(text(&mut user, "select @pub"), ["4"]);
    // Go: "A session the policy does not mask keeps its behavior."
    run(&mut user, "set role all");
    assert_eq!(
        text(&mut user, "select 1 from sv_src where setvar(c, 5) is not null and setvar('x', c) is not null"),
        ["1"]
    );
    assert_eq!(text(&mut user, "select @secret, @x"), ["5 secret"]);
    run(&mut user, "set @secret = null, @x = null");

    // Go: "GET_LOCK keeps its name; the other lock functions and ordinary
    // names are unaffected."
    run(&mut user, "set role none");
    for sql in [
        "select get_lock(c, 0) from sv_src",
        "select get_lock(concat('k', c), 0) from sv_src",
        "select 1 from sv_src where get_lock(c, 0) = 1",
        "select 1 from (select get_lock(c, 0) from sv_src) d",
        "select 1 from (select c from sv_src) d where get_lock(d.c, 0) = 1",
    ] {
        refused_with(&mut user, sql, "masking policy cannot be preserved through GET_LOCK");
    }
    assert_eq!(text(&mut other, "select is_free_lock('secret'), is_free_lock('ksecret')"), ["1 1"]);
    assert_eq!(
        text(
            &mut user,
            "select get_lock('sv_const', 0), get_lock(k, 0), get_lock(concat('k', k), 0) from sv_src where get_lock('sv_where', 0) = 1"
        ),
        ["1 1 1"]
    );
    assert_eq!(
        text(
            &mut other,
            "select is_free_lock('sv_const'), is_free_lock('pub'), is_free_lock('kpub'), is_free_lock('sv_where')"
        ),
        ["0 0 0 0"]
    );
    assert_eq!(
        text(
            &mut user,
            "select release_lock('sv_const'), release_lock(k), release_lock(concat('k', k)), release_lock('sv_where') from sv_src"
        ),
        ["1 1 1 1"]
    );
    assert_eq!(
        text(
            &mut other,
            "select is_free_lock('sv_const'), is_free_lock('pub'), is_free_lock('kpub'), is_free_lock('sv_where')"
        ),
        ["1 1 1 1"]
    );
    run(&mut user, "set role all");
    assert_eq!(text(&mut user, "select 1 from sv_src where get_lock(c, 0) = 1"), ["1"]);
    assert_eq!(text(&mut other, "select is_free_lock('secret')"), ["0"]);
    assert_eq!(text(&mut user, "select 1 from sv_src where release_lock(c) = 1"), ["1"]);
    assert_eq!(text(&mut other, "select is_free_lock('secret')"), ["1"]);
    // Go: "In the select list a lock function over the protected column is a
    // result expression with side effects, which masking cannot substitute
    // into: it is rejected like the other functions of that kind, whoever
    // runs it."
    refused_with(
        &mut user,
        "select get_lock(c, 0) from sv_src",
        "masking policy cannot be preserved through mutable expression",
    );
    run(&mut user, "set role none");

    // Go: "A statement with SETVAR or GET_LOCK is planned for every
    // execution, so neither a policy enabled later, nor a change of the
    // session's roles, nor another session can reuse a plan built when the
    // column was not masked."
    let mut same = login(&stack, &users, "sv_user", 2134);
    for instance in [false, true] {
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        let execute_twice = |tk: &mut Session, name: &str| {
            for _ in 0..2 {
                assert_eq!(text(tk, &format!("execute {name}")), ["1"], "{name}");
            }
            assert_eq!(last_plan_from_cache(tk), "0", "{name} instance={instance}");
        };
        run(&mut root, "alter table sv_src disable masking policy p");
        for tk in [&mut user, &mut same, &mut other] {
            run(tk, "prepare plain from 'select 1 from sv_src where setvar(''x'', id) is not null'");
            run(tk, "prepare st from 'select 1 from sv_src where setvar(''x'', c) is not null'");
            run(tk, "prepare stname from 'select 1 from sv_src where setvar(c, 1) is not null'");
            run(tk, "prepare lkplain from 'select get_lock(k, 0) from sv_src'");
            run(tk, "prepare lk from 'select 1 from sv_src where get_lock(c, 0) = 1'");
            for name in ["plain", "st", "stname", "lkplain", "lk"] {
                execute_twice(tk, name);
            }
            assert_eq!(text(tk, "select release_all_locks()"), ["4"]);
            assert_eq!(text(tk, "select @x, @secret"), ["secret 1"]);
            run(tk, "set @secret = null, @x = null");
        }
        run(&mut root, "alter table sv_src enable masking policy p");
        run(&mut user, "set role all");
        for name in ["st", "stname", "lk"] {
            execute_twice(&mut user, name);
        }
        assert_eq!(text(&mut user, "select @x, @secret, release_all_locks()"), ["secret 1 2"]);
        run(&mut user, "set role none");
        run(&mut user, "set @secret = null, @x = null");
        for tk in [&mut user, &mut same, &mut other] {
            for name in ["st", "stname", "lk"] {
                refused_with(tk, &format!("execute {name}"), NOT_PRESERVED);
            }
            assert_eq!(text(tk, "select @x, @secret, release_all_locks()"), ["NULL NULL 0"]);
            execute_twice(tk, "plain");
            execute_twice(tk, "lkplain");
            assert_eq!(text(tk, "select release_all_locks()"), ["2"]);
        }
    }
}

// Go master `pkg/planner/core/masking_policy_projection_test.go`'s RESTRICT
// ON tests.

/// Go `TestMaskingPolicyRestrictPointUpdateAssignment`.
#[test]
fn masking_policy_restrict_point_update_assignment() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t_pu(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create table t_pu_free(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create masking policy p on t_pu(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select) enable");
    run(&mut root, "create masking policy p_free on t_pu_free(c) as case when current_user()='root@%' then c else mask_full(c) end enable");
    run(&mut root, "create user u_pu identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to u_pu");
    let mut tk = login(&stack, &users, "u_pu", 2132);
    let original = ["1 secret a", "2 hidden b"];
    let reset = |root: &mut Session| {
        for tbl in ["t_pu", "t_pu_free"] {
            run(root, &format!("delete from {tbl}"));
            run(root, &format!("insert into {tbl} values (1,'secret','a'),(2,'hidden','b')"));
        }
    };
    let rows_of = |root: &mut Session, tbl: &str| text(root, &format!("select id, c, c2 from {tbl} order by id"));
    reset(&mut root);
    // Go: "Load the policies, as the fast plans are only taken afterwards."
    assert_eq!(text(&mut tk, "select c from t_pu where id = 1"), ["XXXXXX"]);
    for sql in [
        "update t_pu set c2 = c where id = 1",
        "update t_pu set c2 = c where id in (1, 2)",
        "update t_pu set c2 = concat(c, '!') where id = 1",
        "update t_pu set c = upper(c) where id = 1",
        "update t_pu set c2 = 'k', c = concat(c, 'x') where id in (1, 2)",
    ] {
        denied(&mut tk, sql);
        assert_eq!(rows_of(&mut root, "t_pu"), original, "{sql}");
    }
    refused_with(&mut tk, "prepare st from 'update t_pu set c2 = c where id = ?'", "Access to masked column");
    // Go: "An identity that reads the original value prepares and executes it."
    run(&mut root, "prepare st from 'update t_pu set c2 = c where id = ?'");
    run(&mut root, "set @a = 1");
    run(&mut root, "execute st using @a");
    assert_eq!(rows_of(&mut root, "t_pu"), ["1 secret secret", "2 hidden b"]);
    reset(&mut root);
    // Go: "Not restricted."
    for (sql, expected) in [
        ("update t_pu set c = c where id = 1", vec!["1 secret a", "2 hidden b"]),
        ("update t_pu set c2 = 'w' where id = 1", vec!["1 secret w", "2 hidden b"]),
        ("update t_pu set c = c2 where id in (1, 2)", vec!["1 a a", "2 b b"]),
        ("update t_pu set c = 'new' where id = 2", vec!["1 secret a", "2 new b"]),
    ] {
        run(&mut tk, sql);
        assert_eq!(rows_of(&mut root, "t_pu"), expected, "{sql}");
        reset(&mut root);
    }
    run(&mut tk, "update t_pu_free set c2 = c where id = 1");
    assert_eq!(rows_of(&mut root, "t_pu_free"), ["1 secret secret", "2 hidden b"]);
    run(&mut root, "update t_pu set c2 = c where id in (1, 2)");
    assert_eq!(rows_of(&mut root, "t_pu"), ["1 secret secret", "2 hidden hidden"]);
}

/// Go `TestMaskingPolicyRestrictDirectUpdateAssignment`.
#[test]
fn masking_policy_restrict_direct_update_assignment() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t_da(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create table t_da_free(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create table t_da_dst(id int primary key, c varchar(20))");
    run(&mut root, "create masking policy p on t_da(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (update_select) enable");
    run(&mut root, "create masking policy p_free on t_da_free(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (insert_into_select, delete_select) enable");
    run(&mut root, "create user u_da identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to u_da");
    let mut tk = login(&stack, &users, "u_da", 2132);
    let reset = |root: &mut Session| {
        run(root, "delete from t_da_dst");
        run(root, "insert into t_da_dst values (1,'x')");
        for tbl in ["t_da", "t_da_free"] {
            run(root, &format!("delete from {tbl}"));
            run(root, &format!("insert into {tbl} values (1,'secret','a'),(2,'hidden','b')"));
        }
    };
    let src = |root: &mut Session, tbl: &str| text(root, &format!("select id, c, c2 from {tbl} order by id"));
    let original = vec!["1 secret a", "2 hidden b"];
    reset(&mut root);
    // Go: "UPDATE_SELECT covers an assignment that reads the protected column
    // directly and writes it to another column or another row."
    for sql in [
        "update t_da_dst d join T s on s.id = d.id set d.c = s.c",
        "update t_da_dst d, T set d.c = T.c where d.id = T.id",
        "update t_da_dst d join T s on s.id = d.id set d.c = concat(s.c, '!')",
        "update t_da_dst d join T s on s.id = d.id set d.c = if(s.c = 'secret', 'y', 'n')",
        "update t_da_dst d join T s on s.id = d.id set d.c = length(s.c)",
        "update T set c2 = c",
        "update T set c2 = c order by id limit 1",
        "update T set c2 = 'k', c = upper(c)",
        "update T a join T b on a.id = b.id + 1 set a.c = b.c",
        "update T a join T b on a.id = b.id set a.c = b.c",
        "update T set c = concat(c, 'x')",
        "update t_da_dst d set c = (select s.c from T s where s.id = d.id)",
    ] {
        let sql = sql.replace('T', "t_da");
        denied(&mut tk, &sql);
        assert_eq!(text(&mut root, "select id, c from t_da_dst"), ["1 x"], "{sql}");
        assert_eq!(src(&mut root, "t_da"), original, "{sql}");
    }
    refused_with(&mut tk, "prepare s from 'update t_da set c2 = c where id > ?'", "Access to masked column");
    // Go: "Not restricted: the column assigned to itself, other columns of
    // the table, and comparisons with the protected column."
    for (sql, dst, source) in [
        ("update t_da set c = c", vec!["1 x"], original.clone()),
        ("update t_da a join t_da b on a.id = b.id set a.c = a.c", vec!["1 x"], original.clone()),
        ("update t_da_dst d join t_da s on s.id = d.id set d.c = s.c2", vec!["1 a"], original.clone()),
        ("update t_da_dst d join t_da s on s.c = 'secret' set d.c = 'hit'", vec!["1 hit"], original.clone()),
        ("update t_da set c2 = 'w' where c = 'secret'", vec!["1 x"], vec!["1 secret w", "2 hidden b"]),
        ("update t_da set c = 'new' where c = 'secret'", vec!["1 x"], vec!["1 new a", "2 hidden b"]),
        ("update t_da set c = c2", vec!["1 x"], vec!["1 a a", "2 b b"]),
        ("delete d from t_da_dst d join t_da s on s.id = d.id where s.c = 'secret'", vec![], original.clone()),
    ] {
        run(&mut tk, sql);
        assert_eq!(text(&mut root, "select id, c from t_da_dst"), dst, "{sql}");
        assert_eq!(src(&mut root, "t_da"), source, "{sql}");
        reset(&mut root);
    }
    // Go: "A policy without UPDATE_SELECT keeps writing original values, and
    // so does an identity that the policy does not mask."
    for (who_is_root, tbl) in [(false, "t_da_free"), (true, "t_da")] {
        let who = if who_is_root { &mut root } else { &mut tk };
        run(who, &format!("update t_da_dst d join {tbl} s on s.id = d.id set d.c = s.c"));
        run(who, &format!("update {tbl} set c2 = concat(c, '!')"));
        assert_eq!(text(&mut root, "select id, c from t_da_dst"), ["1 secret"], "{tbl}");
        assert_eq!(src(&mut root, tbl), ["1 secret secret!", "2 hidden hidden!"], "{tbl}");
        reset(&mut root);
    }
    run(&mut root, "alter table t_da modify masking policy p set restrict on none");
    run(&mut tk, "update t_da set c2 = c");
    assert_eq!(src(&mut root, "t_da"), ["1 secret secret", "2 hidden hidden"]);
}

/// Go `TestMaskingPolicyRestrictLateralCorrelation`.
#[test]
fn masking_policy_restrict_lateral_correlation() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t(id int primary key, c varchar(20), copy_c varchar(20))");
    run(&mut root, "create table t_lat_dst(id int primary key, c varchar(20))");
    run(&mut root, "create masking policy p on test.t(c) as case when current_user() = 'root@%' then c else mask_full(c) end restrict on (update_select) enable");
    run(&mut root, "create user 'lateral_reader'@'%' identified by 'pw'");
    run(&mut root, "grant select, update on test.t to 'lateral_reader'@'%'");
    run(&mut root, "grant select, insert, update, delete on test.t_lat_dst to 'lateral_reader'@'%'");
    let mut tk = login(&stack, &users, "lateral_reader", 2132);
    let reset = |root: &mut Session| {
        run(root, "delete from t");
        run(root, "insert into t values (1, 'secret', null)");
        run(root, "delete from t_lat_dst");
        run(root, "insert into t_lat_dst values (1, 'x')");
    };
    let unchanged = |root: &mut Session, sql: &str| {
        assert_eq!(text(root, "select id, c, copy_c from t"), ["1 secret NULL"], "{sql}");
        assert_eq!(text(root, "select id, c from t_lat_dst"), ["1 x"], "{sql}");
    };
    reset(&mut root);
    for sql in [
        "update test.t as s join lateral (select s.c as v) as d on true set s.copy_c = d.v where s.id = 1",
        "update t s, lateral (select s.c as v) d set s.copy_c = d.v",
        "update t s join lateral (select concat(s.c, '!') as v) d on true set s.copy_c = d.v",
        "update t_lat_dst x join t s on s.id = x.id join lateral (select s.c as v) d on true set x.c = d.v",
        "update t s join lateral (select y.v from (select 1 as k) x join lateral (select s.c as v) y on true) d on true set s.copy_c = d.v",
        "update t s join lateral (select v from (select s.c as v) i) d on true set s.copy_c = d.v",
        "update t s join lateral (select (select s.c) as v) d on true set s.copy_c = d.v",
    ] {
        denied(&mut tk, sql);
        unchanged(&mut root, sql);
    }
    // Go: "The same holds for the other restricted operations."
    run(&mut root, "alter table t modify masking policy p set restrict on (insert_into_select, delete_select)");
    for sql in [
        "insert into t_lat_dst select s.id + 1, d.v from t s join lateral (select s.c as v) d on true",
        "insert into t_lat_dst select s.id + 1, d.v from t s, lateral (select y.v from (select 1) x, lateral (select s.c as v) y) d",
        "delete x from t_lat_dst x join t s on s.id = x.id join lateral (select s.c as v) d on true where d.v = 'secret'",
    ] {
        denied(&mut tk, sql);
        unchanged(&mut root, sql);
    }
    run(&mut root, "alter table t modify masking policy p set restrict on (update_select)");
    // Go: "A SELECT is not restricted, and it does not return the original
    // value either: a correlated result of the protected column cannot be
    // masked."
    for sql in [
        "select d.v from t s join lateral (select s.c as v) d on true",
        "select d.v from t s join lateral (select y.v from (select 1) x join lateral (select s.c as v) y on true) d on true",
    ] {
        refused_with(&mut tk, sql, "masking policy cannot be preserved through scalar subquery");
    }
    // Go: "Not restricted: LATERAL tables that read only unprotected
    // columns, and a protected column compared but not returned."
    assert_eq!(text(&mut tk, "select d.v from t s join lateral (select s.id as v) d on true"), ["1"]);
    run(&mut tk, "update t s join lateral (select concat(s.id, '!') as v) d on true set s.copy_c = d.v where s.id = 1");
    assert_eq!(text(&mut root, "select id, c, copy_c from t"), ["1 secret 1!"]);
    reset(&mut root);
    run(&mut tk, "update t s join lateral (select 'hit' as v from dual where s.c = 'secret') d on true set s.copy_c = d.v");
    assert_eq!(text(&mut root, "select id, c, copy_c from t"), ["1 secret hit"]);
    reset(&mut root);
    run(&mut tk, "update t_lat_dst x join t s on s.id = x.id join lateral (select s.id * 10 as v) d on true set x.c = d.v");
    assert_eq!(text(&mut root, "select id, c from t_lat_dst"), ["1 10"]);
    reset(&mut root);
    // Go: "An identity that the policy does not mask copies the original
    // value."
    run(&mut root, "update test.t as s join lateral (select s.c as v) as d on true set s.copy_c = d.v where s.id = 1");
    assert_eq!(text(&mut root, "select id, c, copy_c from t"), ["1 secret secret"]);
}

/// Go `TestMaskingPolicyRestrictOnDuplicateAssignment`.
#[test]
fn masking_policy_restrict_on_duplicate_assignment() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t_od(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create table t_od_free(id int primary key, c varchar(20), c2 varchar(20))");
    run(&mut root, "create table t_od_src(id int primary key, v varchar(20))");
    run(&mut root, "insert into t_od_src values (1, 'from_src')");
    run(&mut root, "create masking policy p on t_od(c) as case when current_role() != 'NONE' or current_user()='root@%' then c else mask_full(c) end restrict on (update_select) enable");
    run(&mut root, "create masking policy p_free on t_od_free(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (insert_into_select, delete_select) enable");
    run(&mut root, "create user u_od identified by 'pw'");
    run(&mut root, "create role r_od");
    run(&mut root, "grant r_od to u_od");
    run(&mut root, "grant select, insert, update, delete on test.* to u_od");
    let mut tk = login(&stack, &users, "u_od", 2132);
    let original = vec!["1 secret a"];
    let reset = |root: &mut Session| {
        for tbl in ["t_od", "t_od_free"] {
            run(root, &format!("delete from {tbl}"));
            run(root, &format!("insert into {tbl} values (1,'secret','a')"));
        }
    };
    let rows_of = |root: &mut Session, tbl: &str| text(root, &format!("select id, c, c2 from {tbl} order by id"));
    reset(&mut root);
    for sql in [
        "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = c",
        "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = t_od.c",
        "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = concat(c, '!')",
        "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = if(c = 'secret', 'y', 'n')",
        "insert into t_od values (1, 'n', 'n') on duplicate key update c = upper(c)",
        "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = 'k', c = concat(c, values(c))",
        "insert into t_od set id = 1, c = 'n' on duplicate key update c2 = c",
        "insert into t_od(id, c2) select id, v from t_od_src on duplicate key update c2 = t_od.c",
        "insert into t_od(id, c2) select id, v from t_od_src on duplicate key update c2 = concat(t_od.c, t_od_src.v)",
    ] {
        denied(&mut tk, sql);
        assert_eq!(rows_of(&mut root, "t_od"), original, "{sql}");
    }
    refused_with(
        &mut tk,
        "prepare s from 'insert into t_od values (?, ?, ?) on duplicate key update c2 = c'",
        "Access to masked column",
    );
    // Go: "Not restricted: the values of the new row, constants, other
    // columns and the protected column assigned to itself."
    for (sql, expected) in [
        ("insert into t_od values (1, 'n', 'm') on duplicate key update c = values(c), c2 = values(c2)", vec!["1 n m"]),
        ("insert into t_od values (1, 'n', 'm') on duplicate key update c2 = 'k'", vec!["1 secret k"]),
        ("insert into t_od values (1, 'n', 'm') on duplicate key update c = c2", vec!["1 a a"]),
        ("insert into t_od values (1, 'n', 'm') on duplicate key update c = c", original.clone()),
        ("insert into t_od values (1, 'n', 'm') on duplicate key update c2 = concat(c2, values(c))", vec!["1 secret an"]),
        ("insert into t_od(id, c2) select id, v from t_od_src on duplicate key update c2 = t_od_src.v", vec!["1 secret from_src"]),
        ("insert into t_od values (2, 'n', 'm') on duplicate key update c2 = 'k'", vec!["1 secret a", "2 n m"]),
    ] {
        run(&mut tk, sql);
        assert_eq!(rows_of(&mut root, "t_od"), expected, "{sql}");
        reset(&mut root);
    }
    // Go: "A policy without UPDATE_SELECT and an identity that the policy does
    // not mask keep writing original values."
    run(&mut tk, "insert into t_od_free values (1, 'n', 'n') on duplicate key update c2 = concat(c, '!')");
    assert_eq!(rows_of(&mut root, "t_od_free"), ["1 secret secret!"]);
    run(&mut root, "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = concat(c, '!')");
    assert_eq!(rows_of(&mut root, "t_od"), ["1 secret secret!"]);
    reset(&mut root);
    // Go: "A cached plan is checked again for the identity that runs it."
    run(&mut tk, "set role all");
    run(&mut tk, "prepare st from 'insert into t_od values (?, ?, ?) on duplicate key update c2 = c'");
    run(&mut tk, "set @a = 1, @b = 'n'");
    run(&mut tk, "execute st using @a, @b, @b");
    assert_eq!(rows_of(&mut root, "t_od"), ["1 secret secret"]);
    run(&mut tk, "execute st using @a, @b, @b");
    reset(&mut root);
    run(&mut tk, "set role none");
    refused_with(&mut tk, "execute st using @a, @b, @b", "Access to masked column");
    assert_eq!(rows_of(&mut root, "t_od"), original);
    run(&mut tk, "set role all");
    run(&mut tk, "execute st using @a, @b, @b");
    assert_eq!(rows_of(&mut root, "t_od"), ["1 secret secret"]);
    reset(&mut root);
    run(&mut root, "alter table t_od modify masking policy p set restrict on none");
    run(&mut tk, "set role none");
    run(&mut tk, "insert into t_od values (1, 'n', 'n') on duplicate key update c2 = c");
    assert_eq!(rows_of(&mut root, "t_od"), ["1 secret secret"]);
}

/// Go `TestMaskingPolicyRestrictDirectUpdateAssignmentPlanCache`, without
/// its `PlanCacheKeyTestClone` hook.
#[test]
fn masking_policy_restrict_direct_update_assignment_plan_cache() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create user da_role_user identified by 'pw'");
        run(&mut root, "create role da_unmask_role");
        run(&mut root, "grant da_unmask_role to da_role_user");
        run(&mut root, "grant select,update on test.* to da_role_user");
        run(&mut root, "create table test.da_src(id int primary key, c varchar(20), c2 varchar(20))");
        run(&mut root, "create table test.da_dst(id int primary key, c varchar(20))");
        run(&mut root, "insert into test.da_src values (1, 'secret', 'a')");
        run(&mut root, "insert into test.da_dst values (1, 'x')");
        run(&mut root, "create masking policy p on test.da_src(c) as case when current_role() != 'NONE' then c else mask_full(c) end restrict on (update_select)");
        let mut user = login(&stack, &users, "da_role_user", 2132);
        let mut other = login(&stack, &users, "da_role_user", 2133);
        for sql in [
            "update test.da_src set c2 = c where id > ?",
            "update test.da_dst d join test.da_src s on s.id = d.id set d.c = s.c where d.id > ?",
        ] {
            run(&mut root, "update test.da_src set c2 = 'a'");
            run(&mut root, "update test.da_dst set c = 'x'");
            run(&mut user, "set role all");
            run(&mut user, "set @a = 5");
            run(&mut user, &format!("prepare st from '{sql}'"));
            for _ in 0..2 {
                run(&mut user, "execute st using @a");
            }
            assert_eq!(last_plan_from_cache(&mut user), "1", "{sql} instance={instance}");
            // Go: "The cached plan is checked again for the identity that
            // runs it."
            run(&mut user, "set role none");
            refused_with(&mut user, "execute st using @a", "Access to masked column");
            if instance {
                // Go: "So is the plan another session finds in the instance
                // cache."
                run(&mut other, "set role all");
                run(&mut other, "set @a = 0");
                run(&mut other, &format!("prepare st from '{sql}'"));
                run(&mut other, "set role none");
                refused_with(&mut other, "execute st using @a", "Access to masked column");
                run(&mut other, "deallocate prepare st");
            }
            run(&mut user, "set @a = 0");
            refused_with(&mut user, "execute st using @a", "Access to masked column");
            assert_eq!(text(&mut root, "select c2 from test.da_src"), ["a"], "{sql}");
            assert_eq!(text(&mut root, "select c from test.da_dst"), ["x"], "{sql}");
            run(&mut user, "set role all");
            run(&mut user, "execute st using @a");
            assert_eq!(last_plan_from_cache(&mut user), "1", "{sql} instance={instance}");
            if sql.contains("da_dst") {
                assert_eq!(text(&mut root, "select c from test.da_dst"), ["secret"]);
            } else {
                assert_eq!(text(&mut root, "select c2 from test.da_src"), ["secret"]);
            }
            run(&mut user, "deallocate prepare st");
        }
    }
}

/// Go `pkg/session/test/nontransactionaltest`'s
/// `TestNonTransactionalDMLWithMaskedShardColumn`.
#[test]
fn non_transactional_dml_with_masked_shard_column() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create user nt_masked identified by 'pw', nt_unmasked identified by 'pw'");
    run(&mut root, "grant select, update, delete on test.* to nt_masked, nt_unmasked");
    let mut masked = login(&stack, &users, "nt_masked", 2132);
    let mut unmasked = login(&stack, &users, "nt_unmasked", 2133);
    let reset = |root: &mut Session, policy: &str| {
        run(root, "drop table if exists t");
        run(root, "create table t(id int primary key, c varchar(20), v int, key(c))");
        run(root, "insert into t values (1, 'aa', 0), (2, 'bb', 0), (3, 'cc', 0), (4, null, 0)");
        if !policy.is_empty() {
            run(root, &format!("create masking policy p on t(c) as {policy} enable"));
        }
    };
    const MASKED_ERR: &str = "shard column c is masked for the current user";
    let dmls = ["delete from t", "update t set v = 1"];
    let check = |tk: &mut Session, root: &mut Session, dml: &str| {
        assert_eq!(text(tk, &format!("batch on c limit 1 {dml}")), ["4 all succeeded"], "{dml}");
        if dml.starts_with("delete") {
            assert_eq!(text(root, "select count(*) from t"), ["0"], "{dml}");
        } else {
            assert_eq!(text(root, "select count(*) from t where v = 1"), ["4"], "{dml}");
        }
    };
    // Go: "Shard boundaries read through a mask would match no stored row:
    // the statement is rejected before any job runs, in every form."
    for as_root in [true, false] {
        for dml in dmls {
            reset(&mut root, "mask_full(c)");
            let tk = if as_root { &mut root } else { &mut masked };
            for form in ["", "dry run ", "dry run query "] {
                refused_with(tk, &format!("batch on c limit 1 {form}{dml}"), MASKED_ERR);
            }
            assert_eq!(text(&mut root, "select count(*) from t where v = 0"), ["4"]);
            // Go: "Another shard column still works on the same table."
            let tk = if as_root { &mut root } else { &mut masked };
            assert_eq!(text(tk, &format!("batch on id limit 1 {dml}")), ["4 all succeeded"], "{dml}");
        }
    }
    // Go: "A user who cannot select the shard column gets the errors and
    // output of a table without policy, so the check does not reveal the
    // policy."
    run(&mut root, "create user nt_none identified by 'pw', nt_dml identified by 'pw', nt_other_col identified by 'pw'");
    let mut connection_id = 2140;
    for policy in ["mask_full(c)", ""] {
        reset(&mut root, policy);
        run(&mut root, "grant update, delete on test.t to nt_dml");
        run(&mut root, "grant select(id, v), update, delete on test.t to nt_other_col");
        for user in ["nt_none", "nt_dml", "nt_other_col"] {
            connection_id += 1;
            let mut tk = login_without_database(&stack, &users, user, connection_id);
            let select_err = format!("1142|SELECT command denied to user '{user}'@'%' for table 't'");
            for dml in ["delete from test.t", "update test.t set v = 1"] {
                for form in ["", "dry run "] {
                    assert_eq!(refused(&mut tk, &format!("batch on c limit 1 {form}{dml}")), select_err, "{user} {dml}");
                }
                assert_eq!(
                    text(&mut tk, &format!("batch on c limit 1 dry run query {dml}")),
                    ["SELECT `c` FROM `test`.`t` WHERE TRUE ORDER BY IF(ISNULL(`c`),0,1),`c`"]
                );
            }
        }
        assert_eq!(text(&mut root, "select count(*) from t where v = 0"), ["4"]);
    }
    // Go: "A column-level SELECT privilege on the shard column is enough to
    // see the masked values, hence to be told about the mask."
    reset(&mut root, "mask_full(c)");
    run(&mut root, "create user nt_shard_col identified by 'pw'");
    run(&mut root, "grant select(c), update, delete on test.t to nt_shard_col");
    let mut shard_col = login_without_database(&stack, &users, "nt_shard_col", 2150);
    for form in ["", "dry run ", "dry run query "] {
        refused_with(&mut shard_col, &format!("batch on c limit 1 {form}delete from test.t"), MASKED_ERR);
    }
    // Go: "A user the policy does not mask reads the stored boundaries."
    for dml in dmls {
        reset(&mut root, "case when current_user() = 'nt_unmasked@%' then c else mask_full(c) end");
        refused_with(&mut masked, &format!("batch on c limit 1 {dml}"), MASKED_ERR);
        let rows = text(&mut unmasked, &format!("batch on c limit 1 dry run {dml}"));
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows[1].contains("'cc'"), "{rows:?}");
        check(&mut unmasked, &mut root, dml);
    }
    // Go: "A disabled policy and a table without policy are not affected."
    for dml in dmls {
        reset(&mut root, "mask_full(c)");
        run(&mut root, "alter table t disable masking policy p");
        check(&mut masked, &mut root, dml);
        reset(&mut root, "");
        check(&mut masked, &mut root, dml);
    }
}

/// Go master `tests/integrationtest/t/privilege/column_masking_policy.test`'s
/// prepared-statement cases: a policy changed after PREPARE applies to the
/// next EXECUTE.
#[test]
fn a_changed_masking_policy_applies_to_a_prepared_statement() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t_prep(id int primary key, c varchar(20))");
    run(&mut root, "insert into t_prep values (1, 'sierra'), (2, 'tango')");
    run(&mut root, "create user cmp_prepare identified by 'pw'");
    run(&mut root, "grant select on test.t_prep to cmp_prepare");
    run(&mut root, "create masking policy p_prep on t_prep(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable");
    let mut user = login(&stack, &users, "cmp_prepare", 2132);
    run(&mut user, "prepare st from 'select c from t_prep where c = ? order by id'");
    run(&mut user, "set @pval = 'sierra'");
    assert_eq!(text(&mut user, "execute st using @pval"), ["XXXXXX"]);
    run(&mut root, "alter table t_prep modify masking policy p_prep set expression = c");
    assert_eq!(text(&mut user, "execute st using @pval"), ["sierra"]);
    run(&mut root, "alter table t_prep disable masking policy p_prep");
    run(&mut root, "alter table t_prep modify masking policy p_prep set expression = mask_full(c)");
    assert_eq!(text(&mut user, "execute st using @pval"), ["sierra"]);
    run(&mut root, "alter table t_prep enable masking policy p_prep");
    assert_eq!(text(&mut user, "execute st using @pval"), ["XXXXXX"]);
    run(&mut root, "alter table t_prep drop masking policy p_prep");
    assert_eq!(text(&mut user, "execute st using @pval"), ["sierra"]);
    run(&mut root, "create masking policy p_prep on t_prep(c) as mask_partial(c, 1, 1, '*') enable");
    assert_eq!(text(&mut user, "execute st using @pval"), ["s****a"]);
}

/// Go master `pkg/executor`'s `TestShowMaskingPolicies`.
#[test]
fn show_masking_policies() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = root_session(&stack, 2131);
    run(&mut tk, "create table t (id int, c char(120))");
    run(&mut tk, "create masking policy p on t(c) as c");
    // Go: "Initial state: expression is bare column reference, so CUSTOM
    // type, no restrict".
    assert_eq!(text(&mut tk, "show masking policies for t"), ["p c `c` ENABLED CUSTOM NONE"]);
    assert_eq!(
        text(&mut tk, "show masking policies for t where column_name = 'c'"),
        ["p c `c` ENABLED CUSTOM NONE"]
    );
    assert!(text(&mut tk, "show masking policies for t where column_name = 'missing'").is_empty());
    let create = text(&mut tk, "show create table t");
    assert_eq!(create.len(), 1);
    assert!(create[0].contains("/* MASKING POLICY `p` ENABLED */"), "{create:?}");
}

// Go master `masking_policy_projection_test.go`'s tests of sessions that log
// in.

/// Go `TestMaskingPolicyRoleResultPlanCache`.
#[test]
fn masking_policy_role_result_plan_cache() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create user role_cache_user identified by 'pw'");
        run(&mut root, "create role role_cache_unmask");
        run(&mut root, "grant role_cache_unmask to role_cache_user");
        run(&mut root, "grant select on test.* to role_cache_user");
        run(&mut root, "create table test.role_cache_result(id int primary key,c varchar(64))");
        run(&mut root, "insert into test.role_cache_result values (1,'secret')");
        run(&mut root, "create masking policy p on test.role_cache_result(c) as case when current_role() != 'NONE' then c else mask_full(c) end");
        let mut tk = login(&stack, &users, "role_cache_user", 2132);
        run(&mut tk, "prepare st from 'select c from test.role_cache_result where id=?'");
        run(&mut tk, "set @a=1");
        for (i, role) in ["all", "none", "all"].into_iter().enumerate() {
            run(&mut tk, &format!("set role {role}"));
            let value = if role == "none" { "XXXXXX" } else { "secret" };
            assert_eq!(text(&mut tk, "execute st using @a"), [value], "{role} instance={instance}");
            let hit = if i == 0 { "0" } else { "1" };
            assert_eq!(last_plan_from_cache(&mut tk), hit, "{role} instance={instance}");
        }
    }
}

/// Go `TestMaskingPolicyCurrentRoleFoldsOutsidePolicies`.
#[test]
fn masking_policy_current_role_folds_outside_policies() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create user role_fold_user identified by 'pw'");
    run(&mut root, "create role role_fold_unmask");
    run(&mut root, "grant role_fold_unmask to role_fold_user");
    run(&mut root, "grant select on test.* to role_fold_user");
    run(&mut root, "create table role_fold_plain(id int primary key, c int)");
    run(&mut root, "insert into role_fold_plain values (1, 1)");
    run(&mut root, "create table role_fold_masked(id int primary key, c varchar(20))");
    run(&mut root, "insert into role_fold_masked values (1, 'secret')");
    run(&mut root, "create masking policy p on role_fold_masked(c) as case when current_role() != 'NONE' then c else mask_full(c) end enable");
    let mut tk = login(&stack, &users, "role_fold_user", 2132);
    run(&mut tk, "set role none");
    // Go: "CURRENT_ROLE() stays a statement constant outside masking
    // policies, so a constant false role guard reads no rows."
    assert_eq!(
        text(&mut tk, "explain format='brief' select * from role_fold_plain where current_role() <> 'NONE'"),
        ["TableDual 0.00 root  rows:0"]
    );
    assert!(text(&mut tk, "select * from role_fold_plain where current_role() <> 'NONE'").is_empty());
    run(&mut tk, "set role all");
    assert_eq!(text(&mut tk, "select * from role_fold_plain where current_role() <> 'NONE'"), ["1 1"]);
    // Go: "The policy still sees the role active for each statement."
    for role in ["all", "none", "all", "none"] {
        run(&mut tk, &format!("set role {role}"));
        let value = if role == "none" { "XXXXXX" } else { "secret" };
        assert_eq!(text(&mut tk, "select c from role_fold_masked"), [value], "{role}");
        assert_eq!(text(&mut tk, "select c from role_fold_masked where id = 1"), [value], "{role}");
    }
}

/// Go `TestMaskingPolicyDDLPlanCache`.
#[test]
fn masking_policy_ddl_plan_cache() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create table masking_ddl_cache(id int primary key,c varchar(20))");
        run(&mut root, "insert into masking_ddl_cache values(1,'secret')");
        run(&mut root, "create user masking_ddl_reader identified by 'pw'");
        run(&mut root, "grant select on test.* to masking_ddl_reader");
        let mut reader = login(&stack, &users, "masking_ddl_reader", 2132);
        run(&mut reader, "prepare st from 'select c from masking_ddl_cache where id>=? order by id'");
        run(&mut reader, "set @id=1");
        for (ddl, want) in [
            ("", "secret"),
            ("create masking policy p on masking_ddl_cache(c) as mask_full(c)", "XXXXXX"),
            ("alter table masking_ddl_cache modify masking policy p set expression=c", "secret"),
            ("alter table masking_ddl_cache modify masking policy p set expression=mask_full(c)", "XXXXXX"),
            ("alter table masking_ddl_cache disable masking policy p", "secret"),
            ("alter table masking_ddl_cache enable masking policy p", "XXXXXX"),
            ("alter table masking_ddl_cache drop masking policy p", "secret"),
        ] {
            if !ddl.is_empty() {
                run(&mut root, ddl);
            }
            for _ in 0..2 {
                assert_eq!(text(&mut reader, "execute st using @id"), [want], "{ddl} instance={instance}");
            }
            assert_eq!(last_plan_from_cache(&mut reader), "1", "{ddl} instance={instance}");
        }
    }
}

/// Go `TestMaskingPolicyNonPreparedPlanCache`.
#[test]
fn masking_policy_non_prepared_plan_cache() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create user np_mask_user identified by 'pw'");
        run(&mut root, "create role np_mask_role");
        run(&mut root, "grant np_mask_role to np_mask_user");
        run(&mut root, "grant select on test.* to np_mask_user");
        run(&mut root, "create table test.np_mask(id int primary key,c varchar(64))");
        run(&mut root, "insert into test.np_mask values (1,'secret')");
        run(
            &mut root,
            "create masking policy p on test.np_mask(c) as case when current_user()='np_mask_user@%' and user()='np_mask_user@192.0.2.1' and current_role()!='NONE' then c else mask_full(c) end",
        );
        for (session_idx, host) in ["192.0.2.1", "192.0.2.2"].into_iter().enumerate() {
            let mut tk = login_at(&stack, &users, "np_mask_user", host, 2132 + session_idx as u64);
            run(&mut tk, "set tidb_enable_non_prepared_plan_cache=1");
            for (role_idx, role) in ["all", "none", "all"].into_iter().enumerate() {
                run(&mut tk, &format!("set role {role}"));
                let value = if session_idx == 0 && role != "none" { "secret" } else { "XXXXXX" };
                for attempt in 0..2 {
                    assert_eq!(text(&mut tk, "select c from test.np_mask where id>=1"), [value], "{host} {role}");
                    let hit = if attempt == 0 && role_idx == 0 && (!instance || session_idx == 0) { "0" } else { "1" };
                    assert_eq!(last_plan_from_cache(&mut tk), hit, "{host} {role} attempt {attempt} instance={instance}");
                }
            }
        }
    }
}

/// Go `TestMaskingPolicyIdentityPlanCache`.
#[test]
fn masking_policy_identity_plan_cache() {
    for instance in [false, true] {
        let (stack, users) = cop_backed_stack();
        let mut root = root_session(&stack, 2131);
        run(&mut root, &format!("set global tidb_enable_instance_plan_cache={}", u8::from(instance)));
        run(&mut root, "create table t_identity(id int primary key,c varchar(64))");
        run(&mut root, "insert into t_identity values (1,'secret'),(2,'secret')");
        run(&mut root, "create user 'u_identity'@'%' identified by 'pw'");
        run(&mut root, "grant select on test.* to 'u_identity'@'%'");
        let mut connection_id = 2140;
        for function in ["mask_full", "user", "session_user", "system_user"] {
            let policy = if function == "mask_full" {
                "mask_full(c)".to_owned()
            } else {
                format!("case when current_user()='u_identity@%' and {function}()='u_identity@192.0.2.1' then c else mask_full(c) end")
            };
            run(&mut root, &format!("create or replace masking policy p on t_identity(c) as {policy}"));
            for (sql, params, rows) in [
                ("select c from t_identity where id = ?", "@a", 1),
                ("select c from t_identity where id in (?, ?)", "@a,@b", 2),
                ("select c from t_identity where id >= ? order by id", "@a", 2),
            ] {
                for (session_idx, host) in ["192.0.2.1", "192.0.2.2"].into_iter().enumerate() {
                    connection_id += 1;
                    let mut tk = login_at(&stack, &users, "u_identity", host, connection_id);
                    run(&mut tk, &format!("prepare st from '{sql}'"));
                    run(&mut tk, "set @a=1,@b=2");
                    let value = if function != "mask_full" && session_idx == 0 { "secret" } else { "XXXXXX" };
                    let expected = vec![value; rows];
                    for attempt in 0..2 {
                        assert_eq!(
                            text(&mut tk, &format!("execute st using {params}")),
                            expected,
                            "{function} {sql} {host} instance={instance}"
                        );
                        let hit = if attempt > 0 || (instance && session_idx > 0) { "1" } else { "0" };
                        assert_eq!(last_plan_from_cache(&mut tk), hit, "{function} {sql} {host} attempt {attempt} instance={instance}");
                    }
                }
            }
        }
    }
}

/// Go `TestMaskingPolicyNestedScalarSubqueryInWrites`.
#[test]
fn masking_policy_nested_scalar_subquery_in_writes() {
    let (stack, users) = cop_backed_stack();
    let mut root = root_session(&stack, 2131);
    run(&mut root, "create table t_w(id int primary key, c varchar(20))");
    run(&mut root, "create table t_wr(id int primary key, c varchar(20))");
    run(&mut root, "create table t_w_plain(id int primary key, c varchar(20))");
    run(&mut root, "create table t_w_dst(id int primary key, c varchar(20))");
    run(&mut root, "create table t_w_other(id int primary key)");
    for tbl in ["t_w", "t_wr", "t_w_plain"] {
        run(&mut root, &format!("insert into {tbl} values (1,'secret'),(2,'hidden')"));
    }
    run(&mut root, "insert into t_w_dst values (1,'x')");
    run(&mut root, "insert into t_w_other values (1)");
    run(&mut root, "create masking policy p on t_w(c) as case when current_user()='root@%' then c else mask_full(c) end enable");
    run(&mut root, "create masking policy pr on t_wr(c) as case when current_user()='root@%' then c else mask_full(c) end restrict on (insert_into_select, update_select, delete_select) enable");
    run(&mut root, "create user u_w identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to u_w");
    let mut tk = login(&stack, &users, "u_w", 2132);
    let unchanged = |root: &mut Session, sql: &str| {
        assert_eq!(text(root, "select id, c from t_w_dst"), ["1 x"], "{sql}");
    };
    // Go: "The fields of a query block nested in a write are results, as in
    // SELECT: a protected scalar subquery among them is rejected in every
    // statement."
    const NOT_PRESERVED_SUBQUERY: &str = "masking policy cannot be preserved through scalar subquery";
    for tbl in ["t_w", "t_wr"] {
        for sub in [
            format!("(select max(i.c) from {tbl} i)"),
            format!("(select i.c from {tbl} i order by i.id limit 1)"),
            format!("(select max(i.c) from {tbl} i where i.id = d.id)"),
        ] {
            let correlated = sub.contains("d.id");
            for sql in [
                format!("update t_w_dst d set c = (select {sub})"),
                format!("update t_w_dst d set c = (select (select {sub}))"),
                format!("update t_w_dst d set c = (select {sub} from t_w_other)"),
                format!("update t_w_dst d set c = concat((select {sub}), '!')"),
                format!("update t_w_dst d, t_w_other o set d.c = (select {sub}) where d.id = o.id"),
                format!("update t_w_dst d, (select {sub} m) s set d.c = s.m"),
                format!("update t_w_dst d, (select (select {sub}) m) s set d.c = s.m"),
                format!("with s as (select {sub} m) update t_w_dst d, s set d.c = s.m"),
                format!("update t_w_dst d set c = (select 1 from (select {sub} m) s where s.m = 'secret')"),
                format!("insert into t_w_dst values (5, (select {sub}))"),
                format!("insert into t_w_dst select 5, {sub}"),
                format!("insert into t_w_dst select 5, (select {sub}) from t_w_other"),
                format!("insert into t_w_dst select 5, m from (select {sub} m) s"),
                format!("insert into t_w_dst set id = 5, c = (select {sub})"),
                format!("replace into t_w_dst values (1, (select {sub}))"),
                format!("replace into t_w_dst select 1, {sub}"),
                format!("insert into t_w_dst values (1, 'z') on duplicate key update c = (select {sub})"),
                format!("set @v = (select {sub})"),
                format!("do (@v := (select {sub}))"),
            ] {
                if correlated && (sql.contains(" s set ") || !sql.contains("t_w_dst d")) {
                    continue;
                }
                let error = refused(&mut tk, &sql);
                // Go: "RESTRICT ON is checked first for the subqueries of
                // UPDATE."
                if tbl == "t_wr" && (sql.starts_with("update") || sql.starts_with("with")) {
                    assert!(error.starts_with(MASKED_COLUMN_DENIED), "{sql}: {error}");
                } else {
                    assert!(error.contains(NOT_PRESERVED_SUBQUERY), "{sql}: {error}");
                }
                unchanged(&mut root, &sql);
            }
        }
    }
    assert_eq!(text(&mut tk, "select @v"), ["NULL"]);
    refused_with(
        &mut tk,
        "prepare s from 'update t_w_dst set c = (select (select max(i.c) from t_w i)) where id > ?'",
        NOT_PRESERVED_SUBQUERY,
    );
    // Go: "Without RESTRICT ON the same shapes are still rejected."
    run(&mut root, "alter table t_wr modify masking policy pr set restrict on none");
    refused_with(&mut tk, "update t_w_dst set c = (select (select max(i.c) from t_wr i))", NOT_PRESERVED_SUBQUERY);
    refused_with(&mut tk, "update t_w_dst, (select (select max(i.c) from t_wr i) m) s set c = s.m", NOT_PRESERVED_SUBQUERY);
    unchanged(&mut root, "restrict on none");
    // Go: "A scalar subquery in the assignment itself stores its masked
    // value."
    for sub in [
        "(select max(i.c) from t_w i)",
        "(select i.c from t_w i order by i.id limit 1)",
        "(select i.c from t_w i where i.id = t_w_dst.id)",
    ] {
        run(&mut tk, &format!("update t_w_dst set c = {sub}"));
        assert_eq!(text(&mut root, "select id, c from t_w_dst"), ["1 XXXXXX"], "{sub}");
        run(&mut root, "update t_w_dst set c = 'x'");
    }
    // Go: "Predicates keep comparing masked values, and MIN/MAX of a
    // subquery as original, in the statement and in the query blocks nested
    // in it. A subquery that is only compared does not make its fields
    // results."
    for (cond, rows) in [
        ("(select max(i.c) from t_w i) = 'secret'", "1 hit"),
        ("(select max(i.c) from t_w i) = 'XXXXXX'", "1 x"),
        ("(select i.c from t_w i where i.id = d.id) = 'secret'", "1 x"),
        ("(select i.c from t_w i where i.id = d.id) = 'XXXXXX'", "1 hit"),
    ] {
        for where_clause in [
            cond.to_owned(),
            format!("(select {cond})"),
            format!("(select (select {cond}))"),
            format!("(select m from (select {cond} m) s)"),
            format!("d.id in (select d.id from t_w_other where {cond})"),
            format!("exists (select 1 from t_w_other having {cond})"),
        ] {
            run(&mut tk, &format!("update t_w_dst d set c = 'hit' where {where_clause}"));
            assert_eq!(text(&mut root, "select id, c from t_w_dst"), [rows], "{where_clause}");
            run(&mut root, "update t_w_dst set c = 'x'");
            run(&mut tk, &format!("delete d from t_w_dst d where {where_clause}"));
            if rows == "1 hit" {
                assert!(text(&mut root, "select id, c from t_w_dst").is_empty(), "{where_clause}");
                run(&mut root, "insert into t_w_dst values (1,'x')");
            }
            unchanged(&mut root, &where_clause);
        }
    }
    // Go: "Tables without a policy are not affected."
    run(&mut tk, "update t_w_dst set c = (select (select max(i.c) from t_w_plain i))");
    assert_eq!(text(&mut root, "select id, c from t_w_dst"), ["1 secret"]);
    run(&mut root, "update t_w_dst set c = 'x'");
    run(&mut tk, "prepare s from 'update t_w_dst set c = (select (select max(i.c) from t_w_plain i)) where id > ?'");
    run(&mut tk, "set @a = 0");
    run(&mut tk, "execute s using @a");
    assert_eq!(text(&mut root, "select id, c from t_w_dst"), ["1 secret"]);
    run(&mut root, "update t_w_dst set c = 'x'");
    // Go: "The shape is unsupported whoever runs it."
    refused_with(&mut root, "update t_w_dst set c = (select (select max(i.c) from t_w i))", NOT_PRESERVED_SUBQUERY);
    run(&mut root, "update t_w_dst set c = (select max(i.c) from t_w i)");
    assert_eq!(text(&mut root, "select id, c from t_w_dst"), ["1 secret"]);
}
