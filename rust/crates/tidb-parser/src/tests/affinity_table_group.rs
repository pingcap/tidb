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

//! Go's parser and restore tests of affinity table groups
//! (`TestDDL`'s table option, `TestAffinityTableGroupStatements`,
//! `TestAffinityTableGroupRestoreWithSpecialComment`).

use crate::{parse, parse_multi_with_sql_mode_and_config, parse_with_sql_mode, ParserConfig, SqlMode};
use tidb_ast::{AdminStmt, CreateAffinityTableGroupStmt, DdlStmt, DropAffinityTableGroupStmt, RestoreContext, Stmt};
use tidb_parser_format::RestoreFlags;

/// `testCase{src, ok, restore}` of `TestDDL`'s affinity table group option.
const TABLE_OPTION: &[(&str, Option<&str>)] = &[
    ("create table t (a int) affinity table group = g partition by hash (a) partitions 4", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `g` PARTITION BY HASH (`a`) PARTITIONS 4")),
    ("create table t (a int) AFFINITY TABLE GROUP g", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `g`")),
    ("create table t (a int) affinity table group 'G1'", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `G1`")),
    ("create table t (a int) affinity table group = `select`", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `select`")),
    ("create table t (a int) affinity table group = 'a`b-c'", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `a``b-c`")),
    ("create table t (a int) /*T![affinity_table_group] AFFINITY TABLE GROUP=`g` */", Some("CREATE TABLE `t` (`a` INT) AFFINITY TABLE GROUP = `g`")),
    ("create table t (a int) affinity = 'partition' affinity table group = g", Some("CREATE TABLE `t` (`a` INT) AFFINITY = 'partition' AFFINITY TABLE GROUP = `g`")),
    ("alter table t affinity table group = g", Some("ALTER TABLE `t` AFFINITY TABLE GROUP = `g`")),
    ("alter table t affinity table group 'g', comment 'c'", Some("ALTER TABLE `t` AFFINITY TABLE GROUP = `g`, COMMENT = 'c'")),
    ("create table t (a int) affinity table group", None),
    ("create table t (a int) affinity table group = db.g", None),
    ("create table t (a int) affinity table group = 1", None),
    ("create table t (a int) affinity table g", None),
    ("create table t (a int) affinity group g", None),
    ("create table t (a int) partition by hash (a) (partition p0 affinity table group = g)", None),
    ("alter table t affinity table group = g, affinity_policy = 'fixed'", None),
];

/// `TestAffinityTableGroupStatements`'s table.
const STATEMENTS: &[(&str, Option<&str>)] = &[
    ("create affinity table group g partitions 4", Some("CREATE AFFINITY TABLE GROUP `g` PARTITIONS 4")),
    ("CREATE AFFINITY TABLE GROUP IF NOT EXISTS tpcc_atg PARTITIONS 128 MEMBER_SLOTS = 65536", Some("CREATE AFFINITY TABLE GROUP IF NOT EXISTS `tpcc_atg` PARTITIONS 128 MEMBER_SLOTS = 65536")),
    ("create affinity table group g partitions 4 member_slots 16", Some("CREATE AFFINITY TABLE GROUP `g` PARTITIONS 4 MEMBER_SLOTS = 16")),
    ("create affinity table group g partitions 4 member_slots = 0", Some("CREATE AFFINITY TABLE GROUP `g` PARTITIONS 4 MEMBER_SLOTS = 0")),
    ("create affinity table group `select` partitions 1", Some("CREATE AFFINITY TABLE GROUP `select` PARTITIONS 1")),
    ("create affinity table group `a``b-c` partitions 1", Some("CREATE AFFINITY TABLE GROUP `a``b-c` PARTITIONS 1")),
    ("create affinity table group member_slots partitions 2 member_slots 3", Some("CREATE AFFINITY TABLE GROUP `member_slots` PARTITIONS 2 MEMBER_SLOTS = 3")),
    ("drop affinity table group g", Some("DROP AFFINITY TABLE GROUP `g`")),
    ("drop affinity table group if exists `select`", Some("DROP AFFINITY TABLE GROUP IF EXISTS `select`")),
    ("admin repair affinity table group g", Some("ADMIN REPAIR AFFINITY TABLE GROUP `g`")),
    ("admin repair affinity table group `a``b-c` force", Some("ADMIN REPAIR AFFINITY TABLE GROUP `a``b-c` FORCE")),
    ("/*T![affinity_table_group] admin repair affinity table group g force */", Some("ADMIN REPAIR AFFINITY TABLE GROUP `g` FORCE")),
    ("show affinity table groups", Some("SHOW AFFINITY TABLE GROUPS")),
    ("show storage_class transitions", Some("SHOW STORAGE_CLASS TRANSITIONS")),
    ("show storage_class transitions like 'orders%'", Some("SHOW STORAGE_CLASS TRANSITIONS LIKE _UTF8MB4'orders%'")),
    ("show storage_class transitions where direction = 'TO_IA'", Some("SHOW STORAGE_CLASS TRANSITIONS WHERE `direction`=_UTF8MB4'TO_IA'")),
    ("show affinity table groups like 'g%'", Some("SHOW AFFINITY TABLE GROUPS LIKE _UTF8MB4'g%'")),
    ("show affinity table groups where Remaining_slots < 10", Some("SHOW AFFINITY TABLE GROUPS WHERE `Remaining_slots`<10")),
    ("show affinity table group status g", Some("SHOW AFFINITY TABLE GROUP STATUS `g`")),
    ("show affinity table group status g where single_region = 'NO'", Some("SHOW AFFINITY TABLE GROUP STATUS `g` WHERE `single_region`=_UTF8MB4'NO'")),
    ("show affinity table group status `select`", Some("SHOW AFFINITY TABLE GROUP STATUS `select`")),
    ("show create affinity table group g", Some("SHOW CREATE AFFINITY TABLE GROUP `g`")),
    ("show create affinity table group `a``b-c`", Some("SHOW CREATE AFFINITY TABLE GROUP `a``b-c`")),
    ("create affinity table group g partitions 4 Member_Slots = 8", Some("CREATE AFFINITY TABLE GROUP `g` PARTITIONS 4 MEMBER_SLOTS = 8")),
    ("create affinity table group g partitions 4 MEMBER_SLOTS 8", Some("CREATE AFFINITY TABLE GROUP `g` PARTITIONS 4 MEMBER_SLOTS = 8")),
    ("create role member_slots", Some("CREATE ROLE `member_slots`@`%`")),
    ("call member_slots()", Some("CALL `member_slots`()")),
    ("grant member_slots to u", Some("GRANT `member_slots`@`%` TO `u`@`%`")),
    ("create database member_slots", Some("CREATE DATABASE `member_slots`")),
    ("create table member_slots.member_slots (member_slots int)", Some("CREATE TABLE `member_slots`.`member_slots` (`member_slots` INT)")),
    ("select member_slots from member_slots.member_slots", Some("SELECT `member_slots` FROM `member_slots`.`member_slots`")),
    ("create affinity table group db.g partitions 4", None),
    ("create affinity table group g", None),
    ("create affinity table group g partitions = 4", None),
    ("create affinity table group g partitions 'a'", None),
    ("create affinity table group g member_slots 4 partitions 4", None),
    ("create affinity table group g partitions 4 member_slots 4 member_slots 4", None),
    ("create affinity table group g partitions 4 `member_slots` = 8", None),
    ("create affinity table group g partitions 4 member_slot = 8", None),
    ("create affinity table group g partitions 4 slots 8", None),
    ("create affinity table group g partitions 4 member_slots", None),
    ("create affinity table group g partitions 4 placement policy p", None),
    ("create affinity table group g partitions 4 comment 'c'", None),
    ("create or replace affinity table group g partitions 4", None),
    ("create affinity group g partitions 4", None),
    ("alter affinity table group g partitions 8", None),
    ("alter affinity table group g member_slots 8", None),
    ("drop affinity table group db.g", None),
    ("drop affinity table group g, h", None),
    ("admin repair affinity table group db.g", None),
    ("admin repair affinity table group g force force", None),
    ("show affinity table `groups`", None),
    ("show affinity table group status g like 'x'", None),
    ("show affinity table group status", None),
    ("show affinity table group status db.g", None),
    ("show affinity table status g", None),
    ("show affinity table foo", None),
    ("show create affinity table group db.g", None),
];

/// Go `RunTest(t, table, enableWindowFunc, false)`.
fn run_test(table: &[(&str, Option<&str>)], enable_window_function: bool) {
    for (sql, expected) in table {
        let config = ParserConfig { enable_window_function, ..ParserConfig::default() };
        let parsed = parse_multi_with_sql_mode_and_config(sql, SqlMode::default(), config);
        match expected {
            Some(expected) => {
                let statements = parsed.unwrap_or_else(|error| panic!("{sql}: {error:?}"));
                assert_eq!(statements.len(), 1, "{sql}");
                assert_eq!(statements[0].restore(), *expected, "{sql}");
            }
            None => assert!(parsed.is_err(), "source SQL unexpectedly parsed: {sql}"),
        }
    }
}

#[test]
fn test_ddl_affinity_table_group_option() {
    run_test(TABLE_OPTION, false);
}

/// Go `TestAffinityTableGroupStatements`.
#[test]
fn test_affinity_table_group_statements() {
    // GROUPS is a keyword only when window functions are enabled.
    run_test(STATEMENTS, false);
    run_test(STATEMENTS, true);

    // Quoted identifiers under ANSI_QUOTES must not match identifier-based
    // keywords.
    for sql in [
        r#"create affinity table group g partitions 4 "member_slots" = 8"#,
        r#"show affinity table "groups""#,
    ] {
        assert!(parse_with_sql_mode(sql, tidb_mysql::ModeANSIQuotes).is_err(), "{sql}");
    }

    // Existing SHOW AFFINITY keeps parsing to the same statement type.
    for sql in ["show affinity", "show affinity like 't%'", "show affinity where table_name = 't'"] {
        assert_eq!(parse(sql).unwrap().sem_command(), "SHOW AFFINITY", "{sql}");
    }
}

/// Go `TestAffinityTableGroupRestoreWithSpecialComment`.
#[test]
fn test_affinity_table_group_restore_with_special_comment() {
    let special = RestoreFlags::DEFAULT | RestoreFlags::TIDB_SPECIAL_COMMENT;
    for (sql, expected) in [
        ("create affinity table group if not exists g partitions 4 member_slots 8", "/*T![affinity_table_group] CREATE AFFINITY TABLE GROUP IF NOT EXISTS `g` PARTITIONS 4 MEMBER_SLOTS = 8 */"),
        ("drop affinity table group if exists g", "/*T![affinity_table_group] DROP AFFINITY TABLE GROUP IF EXISTS `g` */"),
        ("admin repair affinity table group g force", "ADMIN REPAIR AFFINITY TABLE GROUP `g` FORCE"),
        ("create table t (a int) affinity table group 'g' partition by hash (a) partitions 4", "CREATE TABLE `t` (`a` INT) /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */ PARTITION BY HASH (`a`) PARTITIONS 4"),
        ("alter table t affinity table group g", "ALTER TABLE `t` /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */"),
    ] {
        assert_eq!(parse(sql).unwrap().restore_with_flags(special), expected);
        // The special comment parses back to the same statement.
        assert_eq!(parse(expected).unwrap().restore_with_flags(special), expected);
    }

    // CREATE and DROP are DDL statements; ADMIN REPAIR is a synchronous admin
    // command, not a DDL job.
    let create = parse("create affinity table group g partitions 4").unwrap();
    assert!(matches!(&create, Stmt::Ddl(ddl) if matches!(&**ddl, DdlStmt::CreateAffinityTableGroup(_))));
    assert_eq!(create.sem_command(), "CREATE AFFINITY TABLE GROUP");
    let drop = parse("drop affinity table group g").unwrap();
    assert!(matches!(&drop, Stmt::Ddl(ddl) if matches!(&**ddl, DdlStmt::DropAffinityTableGroup(_))));
    assert_eq!(drop.sem_command(), "DROP AFFINITY TABLE GROUP");
    let repair = parse("admin repair affinity table group g force").unwrap();
    assert!(matches!(&repair, Stmt::Admin(admin) if matches!(&**admin, AdminStmt::RepairAffinityTableGroup(_))));
    assert!(!repair.is_read_only(false));
    assert_eq!(repair.sem_command(), "ADMIN REPAIR AFFINITY TABLE GROUP");

    // Group names containing "*/" cannot be safely wrapped inside a TiDB
    // special comment.
    let mut option = parse("alter table t affinity table group x").unwrap();
    let Stmt::Ddl(ddl) = &mut option else { unreachable!() };
    let DdlStmt::AlterTable(alter) = &mut **ddl else { unreachable!() };
    let tidb_ast::AlterTableAction::SetTableOptions { options } = &mut alter.actions[0] else {
        panic!("{:?}", alter.actions[0])
    };
    options[0] = tidb_ast::TableOption::AffinityTableGroup("a*/b".to_owned());
    for (stmt, plain) in [
        (
            Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::CreateAffinityTableGroup(Box::new(CreateAffinityTableGroupStmt {
                if_not_exists: false,
                group_name: "a*/b".to_owned(),
                partitions: 4,
                member_slots: None,
            })))),
            "CREATE AFFINITY TABLE GROUP `a*/b` PARTITIONS 4",
        ),
        (
            Stmt::Ddl(tidb_ast::NodeBox::new(DdlStmt::DropAffinityTableGroup(Box::new(DropAffinityTableGroupStmt {
                if_exists: false,
                group_name: "a*/b".to_owned(),
            })))),
            "DROP AFFINITY TABLE GROUP `a*/b`",
        ),
        (option, "ALTER TABLE `t` AFFINITY TABLE GROUP = `a*/b`"),
    ] {
        let error = stmt.try_restore_with_context(&RestoreContext::new(special)).unwrap_err();
        assert!(error.contains("comment terminator"), "{error}");
        assert_eq!(stmt.try_restore().as_deref(), Ok(plain));
    }
}
