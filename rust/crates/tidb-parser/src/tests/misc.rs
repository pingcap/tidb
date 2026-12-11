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

//! Transcreation of `pkg/parser/ast/misc_test.go`.

use super::*;

/// Exact rows from Go `pkg/parser/parser_test.go:TestSignedInt64OutOfRange`.
#[test]
fn signed_int64_fields_reject_uint64_only_values() {
    for sql in [
        "recover table by job 18446744073709551612",
        "recover table t 18446744073709551612",
        "admin check index t idx (0, 18446744073709551612)",
        "create user abc@def with max_queries_per_hour 18446744073709551612",
    ] {
        let error = parse(sql).expect_err("signed field must reject a uint64-only value");
        assert!(
            error.message.contains("out of range"),
            "source SQL: {sql}; error: {error:?}"
        );
    }
}

/// `pkg/parser/ast/misc_test.go::TestMiscVisitorCover`.
#[test]
fn test_misc_visitor_cover() {
    for sql in [
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "DO 1",
        "EXPLAIN SELECT 1",
        "PREPARE s FROM @sql",
        "EXECUTE s USING @a",
        "DEALLOCATE PREPARE s",
        "SET @a = 1",
        "USE d",
        "FLUSH TABLES",
        "KILL 1",
        "SHUTDOWN",
    ] {
        assert_full_visitor_traversal(sql);
    }
}

/// `pkg/parser/ast/misc_test.go::TestDDLVisitorCoverMisc`.
#[test]
fn test_ddl_visitor_cover_misc() {
    assert_full_visitor_traversal_multi(
        r#"CREATE TABLE t (c1 SMALLINT UNSIGNED, c2 INT UNSIGNED);
ALTER TABLE t ADD COLUMN a SMALLINT UNSIGNED AFTER b;
ALTER TABLE t ADD COLUMN (a INT, CONSTRAINT CHECK (a > 0));
CREATE INDEX t_i ON t (id);
CREATE DATABASE test CHARACTER SET utf8;
DROP DATABASE test;
DROP INDEX t_i ON t;
DROP TABLE t;
TRUNCATE t;
CREATE TABLE t (jobAbbr CHAR(4) NOT NULL,
CONSTRAINT FOREIGN KEY (jobabbr) REFERENCES ffxi_jobtype (jobabbr)
ON DELETE CASCADE ON UPDATE CASCADE);"#,
    );
}

/// `pkg/parser/ast/misc_test.go::TestDMLVistorCover`.
#[test]
fn test_dml_vistor_cover() {
    assert_full_visitor_traversal_multi(
        r#"DELETE FROM somelog WHERE user = 'jcole' ORDER BY timestamp_column LIMIT 1;
DELETE t1, t2 FROM t1 INNER JOIN t2 INNER JOIN t3 WHERE t1.id=t2.id AND t2.id=t3.id;
SELECT * FROM t WHERE EXISTS(SELECT * FROM t k WHERE t.c = k.c HAVING SUM(c) = 1);
INSERT INTO t_copy SELECT * FROM t WHERE t.x > 5;
(SELECT /*+ TIDB_INLJ(t1) */ a FROM t1 WHERE a=10 AND b=1) UNION
(SELECT /*+ TIDB_SMJ(t2) */ a FROM t2 WHERE a=11 AND b=2) ORDER BY a LIMIT 10;
UPDATE t1 SET col1 = col1 + 1, col2 = col1;
SHOW CREATE TABLE t;
LOAD DATA INFILE '/tmp/t.csv' INTO TABLE t FIELDS TERMINATED BY 'ab' ENCLOSED BY 'b';
IMPORT INTO t FROM '/file.csv'"#,
    );
}

#[test]
fn test_sensitive_statement() {
    for sql in [
        "set password = 'secret'",
        "create user u identified by 'secret'",
        "alter user u identified by 'secret'",
        "grant select on *.* to u",
    ] {
        let statement = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert!(statement.is_sensitive(), "{sql}");
    }
    for sql in [
        "drop user u",
        "revoke select on *.* from u",
        "alter table t add column a int",
        "create database d",
        "create index i on t(a)",
        "create table t(a int)",
        "drop database d",
        "drop index i on t",
        "drop table t",
        "rename table t to u",
        "truncate table t",
    ] {
        let statement = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        assert!(!statement.is_sensitive(), "{sql}");
    }
}

#[test]
fn remaining_misc_statement_restore_source_rows() {
    for (sql, expected) in [
        (
            "trace format = 'json' select 1",
            "TRACE FORMAT = 'json' SELECT 1",
        ),
        (
            "trace plan target = 'estimation' select 1",
            "TRACE PLAN TARGET = 'estimation' SELECT 1",
        ),
        (
            "explain format = 'brief' for connection 42",
            "EXPLAIN FORMAT = 'brief' FOR CONNECTION 42",
        ),
        ("binlog 'abc'", "BINLOG 'abc'"),
        ("kill tidb query 42", "KILL TIDB QUERY 42"),
        ("kill query @id", "KILL QUERY @`id`"),
        (
            "set config tikv log.level = 'debug'",
            "SET CONFIG TIKV LOG.LEVEL = _UTF8MB4'debug'",
        ),
        (
            "set config '127.0.0.1:20160' raftstore.store-pool-size = 4",
            "SET CONFIG '127.0.0.1:20160' RAFTSTORE.STORE-POOL-SIZE = 4",
        ),
        (
            "create statistics if not exists s (correlation) on db.t(a,b)",
            "CREATE STATISTICS IF NOT EXISTS `s` (CORRELATION) ON `db`.`t`(`a`, `b`)",
        ),
        ("drop statistics s", "DROP STATISTICS `s`"),
        ("shutdown", "SHUTDOWN"),
        ("restart", "RESTART"),
        ("help 'contents'", "HELP 'contents'"),
        ("cancel distribution job 7", "CANCEL DISTRIBUTION JOB 7"),
        (
            "calibrate resource workload tpcc",
            "CALIBRATE RESOURCE WORKLOAD TPCC",
        ),
        (
            "calibrate resource start_time = '2024-01-01' end_time = '2024-01-02'",
            "CALIBRATE RESOURCE START_TIME _UTF8MB4'2024-01-01' END_TIME _UTF8MB4'2024-01-02'",
        ),
        (
            "calibrate resource duration = '10m'",
            "CALIBRATE RESOURCE DURATION '10m'",
        ),
        (
            "calibrate resource duration interval 5 minute",
            "CALIBRATE RESOURCE DURATION INTERVAL 5 MINUTE",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

/// `pkg/parser/parser_test.go::TestDeallocate`.
#[test]
fn test_deallocate() {
    for (sql, expected) in [
        ("DEALLOCATE PREPARE test", "DEALLOCATE PREPARE `test`"),
        ("DEALLOCATE PREPARE s3", "DEALLOCATE PREPARE `s3`"),
        ("DEALLOCATE PREPARE ``", "DEALLOCATE PREPARE ``"),
    ] {
        assert_eq!(r(sql), expected, "source SQL: {sql}");
    }
}

/// `pkg/parser/parser_test.go::TestTrace`.
#[test]
fn test_trace() {
    for (sql, expected) in [
        ("trace begin", "TRACE START TRANSACTION"),
        ("trace commit", "TRACE COMMIT"),
        ("trace rollback", "TRACE ROLLBACK"),
        ("trace set a = 1", "TRACE SET @@SESSION.`a`=1"),
        ("trace select c1 from t1", "TRACE SELECT `c1` FROM `t1`"),
        (
            "trace delete t1, t2 from t1 inner join t2 inner join t3 where t1.id=t2.id and t2.id=t3.id;",
            "TRACE DELETE `t1`,`t2` FROM (`t1` JOIN `t2`) JOIN `t3` WHERE `t1`.`id`=`t2`.`id` AND `t2`.`id`=`t3`.`id`",
        ),
        (
            "trace insert into t values (1), (2), (3)",
            "TRACE INSERT INTO `t` VALUES (1),(2),(3)",
        ),
        (
            "trace replace into foo values (1 || 2)",
            "TRACE REPLACE INTO `foo` VALUES (1 OR 2)",
        ),
        (
            "trace update t set id = id + 1 order by id desc;",
            "TRACE UPDATE `t` SET `id`=`id`+1 ORDER BY `id` DESC",
        ),
        (
            "trace select c1 from t1 union (select c2 from t2) limit 1, 1",
            "TRACE SELECT `c1` FROM `t1` UNION (SELECT `c2` FROM `t2`) LIMIT 1,1",
        ),
        (
            "trace format = 'row' select c1 from t1 union (select c2 from t2) limit 1, 1",
            "TRACE SELECT `c1` FROM `t1` UNION (SELECT `c2` FROM `t2`) LIMIT 1,1",
        ),
        (
            "trace format = 'json' update t set id = id + 1 order by id desc;",
            "TRACE FORMAT = 'json' UPDATE `t` SET `id`=`id`+1 ORDER BY `id` DESC",
        ),
        (
            "trace plan select c1 from t1",
            "TRACE PLAN SELECT `c1` FROM `t1`",
        ),
        (
            "trace plan target = 'estimation' select c1 from t1",
            "TRACE PLAN TARGET = 'estimation' SELECT `c1` FROM `t1`",
        ),
        (
            "trace plan target = 'arandomstring' select c1 from t1",
            "TRACE PLAN TARGET = 'arandomstring' SELECT `c1` FROM `t1`",
        ),
    ] {
        assert_eq!(r(sql), expected, "source SQL: {sql}");
    }
}

/// Exact parse/restore table from `pkg/parser/parser_test.go::TestComment`.
#[test]
fn test_comment() {
    let cases = [
        (
            "create table t (c int comment 'comment')",
            Some("CREATE TABLE `t` (`c` INT COMMENT 'comment')"),
        ),
        (
            "create table t (c int) comment = 'comment'",
            Some("CREATE TABLE `t` (`c` INT) COMMENT = 'comment'"),
        ),
        (
            "create table t (c int) comment 'comment'",
            Some("CREATE TABLE `t` (`c` INT) COMMENT = 'comment'"),
        ),
        ("create table t (c int) comment comment", None),
        (
            "create table t (comment text)",
            Some("CREATE TABLE `t` (`comment` TEXT)"),
        ),
        (
            "START TRANSACTION /*!40108 WITH CONSISTENT SNAPSHOT */",
            Some("START TRANSACTION"),
        ),
        (
            "/*comment*/ /*comment*/ select c /* this is a comment */ from t;",
            Some("SELECT `c` FROM `t`"),
        ),
        ("delete from t where a = 7 or 1=1/*' and b = 'p'", None),
        ("create table t (ssl int)", None),
        ("create table t (require int)", None),
        (
            "create table t (account int)",
            Some("CREATE TABLE `t` (`account` INT)"),
        ),
        (
            "create table t (expire int)",
            Some("CREATE TABLE `t` (`expire` INT)"),
        ),
        (
            "create table t (cipher int)",
            Some("CREATE TABLE `t` (`cipher` INT)"),
        ),
        (
            "create table t (issuer int)",
            Some("CREATE TABLE `t` (`issuer` INT)"),
        ),
        (
            "create table t (never int)",
            Some("CREATE TABLE `t` (`never` INT)"),
        ),
        (
            "create table t (subject int)",
            Some("CREATE TABLE `t` (`subject` INT)"),
        ),
        (
            "create table t (x509 int)",
            Some("CREATE TABLE `t` (`x509` INT)"),
        ),
        (
            r#"create user commentUser COMMENT '123456' '{"name": "Tom", "age", 19}"#,
            None,
        ),
        (
            r#"alter user commentUser COMMENT '123456' '{"name": "Tom", "age", 19}"#,
            None,
        ),
        (
            "create user commentUser COMMENT '123456'",
            Some("CREATE USER `commentUser`@`%` COMMENT '123456'"),
        ),
        (
            "alter user commentUser COMMENT '123456'",
            Some("ALTER USER `commentUser`@`%` COMMENT '123456'"),
        ),
        (
            r#"create user commentUser ATTRIBUTE '{"name": "Tom", "age", 19}'"#,
            Some(r#"CREATE USER `commentUser`@`%` ATTRIBUTE '{"name": "Tom", "age", 19}'"#),
        ),
        (
            r#"alter user commentUser ATTRIBUTE '{"name": "Tom", "age", 19}'"#,
            Some(r#"ALTER USER `commentUser`@`%` ATTRIBUTE '{"name": "Tom", "age", 19}'"#),
        ),
    ];

    assert_eq!(cases.len(), 23, "Go source row count drifted");
    for (sql, expected) in cases {
        match expected {
            Some(expected) => assert_eq!(r(sql), expected, "source SQL: {sql}"),
            None => assert!(parse(sql).is_err(), "Go rejects: {sql}"),
        }
    }
}

/// `pkg/parser/parser_test.go::TestSessionManage`.
#[test]
fn test_session_manage() {
    for (sql, expected) in [
        ("kill 23123", "KILL 23123"),
        ("kill CONNECTION_ID()", "KILL CONNECTION_ID()"),
        ("kill connection 23123", "KILL 23123"),
        ("kill query 23123", "KILL QUERY 23123"),
        ("kill tidb 23123", "KILL TIDB 23123"),
        ("kill tidb connection 23123", "KILL TIDB 23123"),
        ("kill tidb query 23123", "KILL TIDB QUERY 23123"),
        ("show processlist", "SHOW PROCESSLIST"),
        ("show full processlist", "SHOW FULL PROCESSLIST"),
        ("shutdown", "SHUTDOWN"),
        ("restart", "RESTART"),
    ] {
        assert_eq!(r(sql), expected, "source SQL: {sql}");
    }
}

/// `pkg/parser/parser_test.go::TestHelp`.
#[test]
fn test_help() {
    assert_eq!(r("HELP 'select'"), "HELP 'select'");
}

/// `pkg/parser/parser_test.go::TestStatisticsOps`.
#[test]
fn test_statistics_ops() {
    for (sql, expected) in [
        (
            "create statistics stats1 (cardinality) on t(a,b,c)",
            Some("CREATE STATISTICS `stats1` (CARDINALITY) ON `t`(`a`, `b`, `c`)"),
        ),
        (
            "create statistics stats2 (dependency) on t(a,b)",
            Some("CREATE STATISTICS `stats2` (DEPENDENCY) ON `t`(`a`, `b`)"),
        ),
        (
            "create statistics stats3 (correlation) on t(a,b)",
            Some("CREATE STATISTICS `stats3` (CORRELATION) ON `t`(`a`, `b`)"),
        ),
        ("create statistics stats3 on t(a,b)", None),
        (
            "create statistics if not exists stats1 (cardinality) on t(a,b,c)",
            Some("CREATE STATISTICS IF NOT EXISTS `stats1` (CARDINALITY) ON `t`(`a`, `b`, `c`)"),
        ),
        (
            "create statistics if not exists stats2 (dependency) on t(a,b)",
            Some("CREATE STATISTICS IF NOT EXISTS `stats2` (DEPENDENCY) ON `t`(`a`, `b`)"),
        ),
        (
            "create statistics if not exists stats3 (correlation) on t(a,b)",
            Some("CREATE STATISTICS IF NOT EXISTS `stats3` (CORRELATION) ON `t`(`a`, `b`)"),
        ),
        ("create statistics if not exists stats3 on t(a,b)", None),
        (
            "create statistics stats1(cardinality) on t(a,b,c)",
            Some("CREATE STATISTICS `stats1` (CARDINALITY) ON `t`(`a`, `b`, `c`)"),
        ),
        ("drop statistics stats1", Some("DROP STATISTICS `stats1`")),
    ] {
        match expected {
            Some(expected) => assert_eq!(r(sql), expected, "{sql}"),
            None => assert!(parse(sql).is_err(), "{sql}"),
        }
    }
}

#[test]
fn statistics_zero_value_and_name_boundaries_match_go_source() {
    assert_eq!(
        r("create statistics 1 (bogus) on a.1(c)"),
        "CREATE STATISTICS `1` (CARDINALITY) ON `a`.`1`(`c`)"
    );
    assert_eq!(
        r("create statistics 'x' (dependency) on 't'(@c)"),
        "CREATE STATISTICS `x` (DEPENDENCY) ON `t`(`c`)"
    );
    assert_eq!(r("drop statistics"), "DROP STATISTICS ``");
    assert_eq!(r("drop statistics @x"), "DROP STATISTICS `x`");
}

#[test]
fn recommend_index_restore_source_rows() {
    for (sql, expected) in [
        ("recommend index run", "RECOMMEND INDEX RUN"),
        (
            "recommend index run with A = 1",
            "RECOMMEND INDEX RUN WITH A = 1",
        ),
        (
            "recommend index run with A = 1, B = 2",
            "RECOMMEND INDEX RUN WITH A = 1, B = 2",
        ),
        (
            "recommend index run for 'select * from t where a=1'",
            "RECOMMEND INDEX RUN FOR 'select * from t where a=1'",
        ),
        (
            "recommend index run for 'select * from t where a=1' with A = 1, B = 2",
            "RECOMMEND INDEX RUN FOR 'select * from t where a=1' WITH A = 1, B = 2",
        ),
        ("recommend index show option", "RECOMMEND INDEX SHOW OPTION"),
        ("recommend index apply 1", "RECOMMEND INDEX APPLY 1"),
        ("recommend index ignore 1", "RECOMMEND INDEX IGNORE 1"),
        (
            "recommend index set A = 1, B = 2, C = 3",
            "RECOMMEND INDEX SET A = 1, B = 2, C = 3",
        ),
        // Go master ebf1b032a5e.
        (
            "recommend index return result for 'select * from t where a=1'",
            "RECOMMEND INDEX RETURN RESULT FOR 'select * from t where a=1'",
        ),
        (
            "recommend index return result for 'select * from t where a=1' with A = 1, B = 2",
            "RECOMMEND INDEX RETURN RESULT FOR 'select * from t where a=1' WITH A = 1, B = 2",
        ),
        (
            "recommend index return result for ''",
            "RECOMMEND INDEX RETURN RESULT FOR ''",
        ),
        (
            "select return, result from result",
            "SELECT `return`,`result` FROM `result`",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
    for sql in [
        "recommend index return result",
        "recommend index return result with A = 1",
        "recommend index return for 'select * from t'",
        "recommend index return results for 'select * from t'",
        "recommend index `return` `result` for 'select * from t'",
        "recommend index return result for select * from t",
    ] {
        assert!(parse(sql).is_err(), "{sql} must not parse");
    }
    // Go `IsReadOnly`: RUN and RETURN RESULT analyze without executing.
    for sql in [
        "recommend index run for 'select * from t where a=1'",
        "recommend index return result for 'select * from t where a=1'",
    ] {
        assert!(parse(sql).unwrap().is_read_only(true), "{sql}");
    }
}

#[test]
fn grant_proxy_restore_source_rows() {
    for (sql, expected) in [
        (
            "GRANT PROXY ON 'localuser'@'localhost' TO 'externaluser'@'somehost'",
            "GRANT PROXY ON `localuser`@`localhost` TO `externaluser`@`somehost`",
        ),
        (
            "GRANT PROXY ON ''@'' TO 'root'@'localhost' WITH GRANT OPTION",
            "GRANT PROXY ON ``@`` TO `root`@`localhost` WITH GRANT OPTION",
        ),
        (
            "GRANT PROXY ON 'proxied_user' TO 'proxy_user1', 'proxy_user2'",
            "GRANT PROXY ON `proxied_user`@`%` TO `proxy_user1`@`%`, `proxy_user2`@`%`",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

#[test]
fn test_table_optimizer_hint_restore() {
    let rows = [
        ("USE_INDEX(t1 c1)", "USE_INDEX(`t1` `c1`)"),
        ("USE_INDEX(test.t1 c1)", "USE_INDEX(`test`.`t1` `c1`)"),
        ("USE_INDEX(@sel_1 t1 c1)", "USE_INDEX(@`sel_1` `t1` `c1`)"),
        ("USE_INDEX(t1@sel_1 c1)", "USE_INDEX(`t1`@`sel_1` `c1`)"),
        (
            "USE_INDEX(test.t1@sel_1 c1)",
            "USE_INDEX(`test`.`t1`@`sel_1` `c1`)",
        ),
        (
            "USE_INDEX(test.t1@sel_1 partition(p0) c1)",
            "USE_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)",
        ),
        ("FORCE_INDEX(t1 c1)", "FORCE_INDEX(`t1` `c1`)"),
        ("FORCE_INDEX(test.t1 c1)", "FORCE_INDEX(`test`.`t1` `c1`)"),
        (
            "FORCE_INDEX(@sel_1 t1 c1)",
            "FORCE_INDEX(@`sel_1` `t1` `c1`)",
        ),
        ("FORCE_INDEX(t1@sel_1 c1)", "FORCE_INDEX(`t1`@`sel_1` `c1`)"),
        (
            "FORCE_INDEX(test.t1@sel_1 c1)",
            "FORCE_INDEX(`test`.`t1`@`sel_1` `c1`)",
        ),
        (
            "FORCE_INDEX(test.t1@sel_1 partition(p0) c1)",
            "FORCE_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)",
        ),
        ("IGNORE_INDEX(t1 c1)", "IGNORE_INDEX(`t1` `c1`)"),
        (
            "IGNORE_INDEX(@sel_1 t1 c1)",
            "IGNORE_INDEX(@`sel_1` `t1` `c1`)",
        ),
        (
            "IGNORE_INDEX(t1@sel_1 c1)",
            "IGNORE_INDEX(`t1`@`sel_1` `c1`)",
        ),
        (
            "IGNORE_INDEX(t1@sel_1 partition(p0, p1) c1)",
            "IGNORE_INDEX(`t1`@`sel_1` PARTITION(`p0`, `p1`) `c1`)",
        ),
        ("ORDER_INDEX(t1 c1)", "ORDER_INDEX(`t1` `c1`)"),
        ("ORDER_INDEX(test.t1 c1)", "ORDER_INDEX(`test`.`t1` `c1`)"),
        (
            "ORDER_INDEX(@sel_1 t1 c1)",
            "ORDER_INDEX(@`sel_1` `t1` `c1`)",
        ),
        ("ORDER_INDEX(t1@sel_1 c1)", "ORDER_INDEX(`t1`@`sel_1` `c1`)"),
        (
            "ORDER_INDEX(test.t1@sel_1 c1)",
            "ORDER_INDEX(`test`.`t1`@`sel_1` `c1`)",
        ),
        (
            "ORDER_INDEX(test.t1@sel_1 partition(p0) c1)",
            "ORDER_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)",
        ),
        ("NO_ORDER_INDEX(t1 c1)", "NO_ORDER_INDEX(`t1` `c1`)"),
        (
            "NO_ORDER_INDEX(test.t1 c1)",
            "NO_ORDER_INDEX(`test`.`t1` `c1`)",
        ),
        (
            "NO_ORDER_INDEX(@sel_1 t1 c1)",
            "NO_ORDER_INDEX(@`sel_1` `t1` `c1`)",
        ),
        (
            "NO_ORDER_INDEX(t1@sel_1 c1)",
            "NO_ORDER_INDEX(`t1`@`sel_1` `c1`)",
        ),
        (
            "NO_ORDER_INDEX(test.t1@sel_1 c1)",
            "NO_ORDER_INDEX(`test`.`t1`@`sel_1` `c1`)",
        ),
        (
            "NO_ORDER_INDEX(test.t1@sel_1 partition(p0) c1)",
            "NO_ORDER_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(t1 c1)",
            "INDEX_LOOKUP_PUSHDOWN(`t1` `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(test.t1 c1)",
            "INDEX_LOOKUP_PUSHDOWN(`test`.`t1` `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(@sel_1 t1 c1)",
            "INDEX_LOOKUP_PUSHDOWN(@`sel_1` `t1` `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(t1@sel_1 c1)",
            "INDEX_LOOKUP_PUSHDOWN(`t1`@`sel_1` `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(test.t1@sel_1 c1)",
            "INDEX_LOOKUP_PUSHDOWN(`test`.`t1`@`sel_1` `c1`)",
        ),
        (
            "INDEX_LOOKUP_PUSHDOWN(test.t1@sel_1 partition(p0) c1)",
            "INDEX_LOOKUP_PUSHDOWN(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)",
        ),
        ("TIDB_SMJ(`t1`)", "TIDB_SMJ(`t1`)"),
        ("TIDB_SMJ(t1)", "TIDB_SMJ(`t1`)"),
        ("TIDB_SMJ(t1,t2)", "TIDB_SMJ(`t1`, `t2`)"),
        ("TIDB_SMJ(@sel1 t1,t2)", "TIDB_SMJ(@`sel1` `t1`, `t2`)"),
        (
            "TIDB_SMJ(t1@sel1,t2@sel2)",
            "TIDB_SMJ(`t1`@`sel1`, `t2`@`sel2`)",
        ),
        ("TIDB_INLJ(t1,t2)", "TIDB_INLJ(`t1`, `t2`)"),
        ("TIDB_INLJ(@sel1 t1,t2)", "TIDB_INLJ(@`sel1` `t1`, `t2`)"),
        (
            "TIDB_INLJ(t1@sel1,t2@sel2)",
            "TIDB_INLJ(`t1`@`sel1`, `t2`@`sel2`)",
        ),
        ("TIDB_HJ(t1,t2)", "TIDB_HJ(`t1`, `t2`)"),
        ("TIDB_HJ(@sel1 t1,t2)", "TIDB_HJ(@`sel1` `t1`, `t2`)"),
        (
            "TIDB_HJ(t1@sel1,t2@sel2)",
            "TIDB_HJ(`t1`@`sel1`, `t2`@`sel2`)",
        ),
        ("MERGE_JOIN(t1,t2)", "MERGE_JOIN(`t1`, `t2`)"),
        ("BROADCAST_JOIN(t1,t2)", "BROADCAST_JOIN(`t1`, `t2`)"),
        ("INL_HASH_JOIN(t1,t2)", "INL_HASH_JOIN(`t1`, `t2`)"),
        ("INL_MERGE_JOIN(t1,t2)", "INL_MERGE_JOIN(`t1`, `t2`)"),
        ("INL_JOIN(t1,t2)", "INL_JOIN(`t1`, `t2`)"),
        ("HASH_JOIN(t1,t2)", "HASH_JOIN(`t1`, `t2`)"),
        ("HASH_JOIN_BUILD(t1)", "HASH_JOIN_BUILD(`t1`)"),
        ("HASH_JOIN_PROBE(t1)", "HASH_JOIN_PROBE(`t1`)"),
        ("LEADING(t1)", "LEADING(`t1`)"),
        ("LEADING(t1, c1)", "LEADING(`t1`, `c1`)"),
        ("LEADING((t1, c1), t2)", "LEADING((`t1`, `c1`), `t2`)"),
        ("LEADING(t1, (c1, t2))", "LEADING(`t1`, (`c1`, `t2`))"),
        (
            "LEADING(((t1, c1), t2), t3)",
            "LEADING(((`t1`, `c1`), `t2`), `t3`)",
        ),
        (
            "LEADING(t1, (c1, (t2, t3)))",
            "LEADING(`t1`, (`c1`, (`t2`, `t3`)))",
        ),
        ("LEADING(t1, c1, t2)", "LEADING(`t1`, `c1`, `t2`)"),
        ("LEADING(@sel1 t1, c1)", "LEADING(@`sel1` `t1`, `c1`)"),
        ("LEADING(@sel1 t1)", "LEADING(@`sel1` `t1`)"),
        (
            "LEADING(@sel1 t1, c1, t2)",
            "LEADING(@`sel1` `t1`, `c1`, `t2`)",
        ),
        (
            "LEADING(@sel1 t1, (c1, t2))",
            "LEADING(@`sel1` `t1`, (`c1`, `t2`))",
        ),
        (
            "LEADING(@sel1 t1, (c1, t2), d3)",
            "LEADING(@`sel1` `t1`, (`c1`, `t2`), `d3`)",
        ),
        ("LEADING(t1@sel1)", "LEADING(`t1`@`sel1`)"),
        ("LEADING(t1@sel1, c1)", "LEADING(`t1`@`sel1`, `c1`)"),
        (
            "LEADING(t1@sel1, c1, t2)",
            "LEADING(`t1`@`sel1`, `c1`, `t2`)",
        ),
        (
            "LEADING((t1@sel1, c1), t2)",
            "LEADING((`t1`@`sel1`, `c1`), `t2`)",
        ),
        (
            "LEADING(t1@sel1, (c1, t2))",
            "LEADING(`t1`@`sel1`, (`c1`, `t2`))",
        ),
        (
            "LEADING(t1@sel1, c1, t2, d3)",
            "LEADING(`t1`@`sel1`, `c1`, `t2`, `d3`)",
        ),
        (
            "LEADING(t1@sel1, (c1, t2), d3)",
            "LEADING(`t1`@`sel1`, (`c1`, `t2`), `d3`)",
        ),
        ("MAX_EXECUTION_TIME(3000)", "MAX_EXECUTION_TIME(3000)"),
        (
            "MAX_EXECUTION_TIME(@sel1 3000)",
            "MAX_EXECUTION_TIME(@`sel1` 3000)",
        ),
        ("USE_INDEX_MERGE(t1 c1)", "USE_INDEX_MERGE(`t1` `c1`)"),
        (
            "USE_INDEX_MERGE(@sel1 t1 c1)",
            "USE_INDEX_MERGE(@`sel1` `t1` `c1`)",
        ),
        (
            "USE_INDEX_MERGE(t1@sel1 c1)",
            "USE_INDEX_MERGE(`t1`@`sel1` `c1`)",
        ),
        ("USE_TOJA(TRUE)", "USE_TOJA(TRUE)"),
        ("USE_TOJA(FALSE)", "USE_TOJA(FALSE)"),
        ("USE_TOJA(@sel1 TRUE)", "USE_TOJA(@`sel1` TRUE)"),
        ("USE_CASCADES(TRUE)", "USE_CASCADES(TRUE)"),
        ("USE_CASCADES(FALSE)", "USE_CASCADES(FALSE)"),
        ("USE_CASCADES(@sel1 TRUE)", "USE_CASCADES(@`sel1` TRUE)"),
        ("QUERY_TYPE(OLAP)", "QUERY_TYPE(OLAP)"),
        ("QUERY_TYPE(OLTP)", "QUERY_TYPE(OLTP)"),
        ("QUERY_TYPE(@sel1 OLTP)", "QUERY_TYPE(@`sel1` OLTP)"),
        ("NTH_PLAN(10)", "NTH_PLAN(10)"),
        ("NTH_PLAN(@sel1 30)", "NTH_PLAN(@`sel1` 30)"),
        ("MEMORY_QUOTA(1 GB)", "MEMORY_QUOTA(1024 MB)"),
        ("MEMORY_QUOTA(@sel1 1 GB)", "MEMORY_QUOTA(@`sel1` 1024 MB)"),
        ("HASH_AGG()", "HASH_AGG()"),
        ("HASH_AGG(@sel1)", "HASH_AGG(@`sel1`)"),
        ("STREAM_AGG()", "STREAM_AGG()"),
        ("STREAM_AGG(@sel1)", "STREAM_AGG(@`sel1`)"),
        ("AGG_TO_COP()", "AGG_TO_COP()"),
        ("AGG_TO_COP(@sel_1)", "AGG_TO_COP(@`sel_1`)"),
        ("LIMIT_TO_COP()", "LIMIT_TO_COP()"),
        ("MERGE()", "MERGE()"),
        ("STRAIGHT_JOIN()", "STRAIGHT_JOIN()"),
        ("NO_INDEX_MERGE()", "NO_INDEX_MERGE()"),
        ("NO_INDEX_MERGE(@sel1)", "NO_INDEX_MERGE(@`sel1`)"),
        ("READ_CONSISTENT_REPLICA()", "READ_CONSISTENT_REPLICA()"),
        (
            "READ_CONSISTENT_REPLICA(@sel1)",
            "READ_CONSISTENT_REPLICA(@`sel1`)",
        ),
        ("QB_NAME(sel1)", "QB_NAME(`sel1`)"),
        (
            "READ_FROM_STORAGE(@sel TIFLASH[t1, t2])",
            "READ_FROM_STORAGE(@`sel` TIFLASH[`t1`, `t2`])",
        ),
        (
            "READ_FROM_STORAGE(@sel TIFLASH[t1 partition(p0)])",
            "READ_FROM_STORAGE(@`sel` TIFLASH[`t1` PARTITION(`p0`)])",
        ),
        (
            "TIME_RANGE('2020-02-02 10:10:10','2020-02-02 11:10:10')",
            "TIME_RANGE('2020-02-02 10:10:10', '2020-02-02 11:10:10')",
        ),
        ("RESOURCE_GROUP(rg1)", "RESOURCE_GROUP(`rg1`)"),
        ("RESOURCE_GROUP(`default`)", "RESOURCE_GROUP(`default`)"),
    ];
    assert_eq!(rows.len(), 109, "source row count drifted");
    for (hint, expected_hint) in rows {
        let sql = format!("select /*+ {hint} */ * from t1 join t2");
        let expected = format!("SELECT /*+ {expected_hint}*/ * FROM `t1` JOIN `t2`");
        let actual = parse(&sql)
            .unwrap_or_else(|error| panic!("{hint}: {error:?}"))
            .restore();
        assert_eq!(actual, expected, "{hint}");
    }
}

/// `pkg/parser/parser_test.go::TestBRIE`.
#[test]
fn test_brie() {
    let cases = [
        (
            "BACKUP DATABASE a TO 'local:///tmp/archive01/'",
            Some("BACKUP DATABASE `a` TO 'local:///tmp/archive01/'"),
        ),
        (
            "BACKUP SCHEMA a TO 'local:///tmp/archive01/'",
            Some("BACKUP DATABASE `a` TO 'local:///tmp/archive01/'"),
        ),
        (
            "BACKUP DATABASE a,b,c TO 'noop://'",
            Some("BACKUP DATABASE `a`, `b`, `c` TO 'noop://'"),
        ),
        ("BACKUP DATABASE a.b TO 'noop://'", None),
        (
            "BACKUP DATABASE * TO 'noop://'",
            Some("BACKUP DATABASE * TO 'noop://'"),
        ),
        ("BACKUP DATABASE *, a TO 'noop://'", None),
        ("BACKUP DATABASE a, * TO 'noop://'", None),
        ("BACKUP DATABASE TO 'noop://'", None),
        (
            "BACKUP TABLE a TO 'noop://' checksum_concurrency 4 compression_level 4 ignore_stats 1 compression_type 'lz4'",
            Some("BACKUP TABLE `a` TO 'noop://' CHECKSUM_CONCURRENCY = 4 COMPRESSION_LEVEL = 4 IGNORE_STATS = 1 COMPRESSION_TYPE = 'lz4'"),
        ),
        (
            "RESTORE TABLE a FROM 'noop://' checksum_concurrency 4 wait_tiflash_ready 1 with_sys_table 1",
            Some("RESTORE TABLE `a` FROM 'noop://' CHECKSUM_CONCURRENCY = 4 WAIT_TIFLASH_READY = 1 WITH_SYS_TABLE = 1"),
        ),
        (
            "BACKUP TABLE a.b TO 'noop://'",
            Some("BACKUP TABLE `a`.`b` TO 'noop://'"),
        ),
        (
            "BACKUP TABLE a.b,c.d,e TO 'noop://'",
            Some("BACKUP TABLE `a`.`b`, `c`.`d`, `e` TO 'noop://'"),
        ),
        ("BACKUP TABLE a.* TO 'noop://'", None),
        ("BACKUP TABLE * TO 'noop://'", None),
        ("BACKUP TABLE TO 'noop://'", None),
        (
            "RESTORE DATABASE * FROM 's3://bucket/path/'",
            Some("RESTORE DATABASE * FROM 's3://bucket/path/'"),
        ),
        (
            "BACKUP DATABASE * TO 'noop://' LAST_BACKUP = '2020-02-02 14:14:14'",
            Some("BACKUP DATABASE * TO 'noop://' LAST_BACKUP = '2020-02-02 14:14:14'"),
        ),
        (
            "BACKUP DATABASE * TO 'noop://' LAST_BACKUP = 1234567890",
            Some("BACKUP DATABASE * TO 'noop://' LAST_BACKUP = 1234567890"),
        ),
        (
            "backup database * to 'noop://' rate_limit 500 MB/second snapshot 5 minute ago",
            Some("BACKUP DATABASE * TO 'noop://' RATE_LIMIT = 500 MB/SECOND SNAPSHOT = 300000000 MICROSECOND AGO"),
        ),
        (
            "backup database * to 'noop://' snapshot = '2020-03-18 18:13:54'",
            Some("BACKUP DATABASE * TO 'noop://' SNAPSHOT = '2020-03-18 18:13:54'"),
        ),
        (
            "backup database * to 'noop://' snapshot = 1234567890",
            Some("BACKUP DATABASE * TO 'noop://' SNAPSHOT = 1234567890"),
        ),
        (
            "restore table g from 'noop://' concurrency 40 checksum 0 online 1",
            Some("RESTORE TABLE `g` FROM 'noop://' CONCURRENCY = 40 CHECKSUM = OFF ONLINE = 1"),
        ),
        (
            "backup table x to 's3://bucket/path/?endpoint=https://test-cluster-s3.local&access-key=aaaaaaaaa&secret-access-key=bbbbbbbb&force-path-style=1'",
            Some("BACKUP TABLE `x` TO 's3://bucket/path/?endpoint=https://test-cluster-s3.local&access-key=aaaaaaaaa&secret-access-key=bbbbbbbb&force-path-style=1'"),
        ),
        (
            "backup database * to 's3://bucket/path/?provider=alibaba&region=us-west-9&storage-class=glacier&sse=AES256&acl=authenticated-read&use-accelerate-endpoint=1' send_credentials_to_tikv = 1",
            Some("BACKUP DATABASE * TO 's3://bucket/path/?provider=alibaba&region=us-west-9&storage-class=glacier&sse=AES256&acl=authenticated-read&use-accelerate-endpoint=1' SEND_CREDENTIALS_TO_TIKV = 1"),
        ),
        (
            "restore database * from 'gcs://bucket/path/?endpoint=https://test-cluster.gcs.local&storage-class=coldline&predefined-acl=OWNER&credentials-file=/data/private/creds.json'",
            Some("RESTORE DATABASE * FROM 'gcs://bucket/path/?endpoint=https://test-cluster.gcs.local&storage-class=coldline&predefined-acl=OWNER&credentials-file=/data/private/creds.json'"),
        ),
        (
            "restore table g from 'noop://' checksum off",
            Some("RESTORE TABLE `g` FROM 'noop://' CHECKSUM = OFF"),
        ),
        (
            "restore table g from 'noop://' checksum optional",
            Some("RESTORE TABLE `g` FROM 'noop://' CHECKSUM = OPTIONAL"),
        ),
        ("backup logs to 'noop://'", Some("BACKUP LOGS TO 'noop://'")),
        (
            "backup logs to 'noop://' start_ts='20220304'",
            Some("BACKUP LOGS TO 'noop://' START_TS = '20220304'"),
        ),
        ("pause backup logs", Some("PAUSE BACKUP LOGS")),
        (
            "pause backup logs gc_ttl='20220304'",
            Some("PAUSE BACKUP LOGS GC_TTL = '20220304'"),
        ),
        ("resume backup logs", Some("RESUME BACKUP LOGS")),
        ("show backup logs status", Some("SHOW BACKUP LOGS STATUS")),
        (
            "show backup logs metadata from 'noop://'",
            Some("SHOW BACKUP LOGS METADATA FROM 'noop://'"),
        ),
        ("show br job 1234", Some("SHOW BR JOB 1234")),
        ("show br job query 1234", Some("SHOW BR JOB QUERY 1234")),
        ("cancel br job 1234", Some("CANCEL BR JOB 1234")),
        (
            "purge backup logs from 'noop://'",
            Some("PURGE BACKUP LOGS FROM 'noop://'"),
        ),
        (
            "purge backup logs from 'noop://' until_ts='2012122304'",
            Some("PURGE BACKUP LOGS FROM 'noop://' UNTIL_TS = '2012122304'"),
        ),
        (
            "restore point from 'noop://log_backup'",
            Some("RESTORE POINT FROM 'noop://log_backup'"),
        ),
        (
            "restore point from 'noop://log_backup' full_backup_storage='noop://full_log'",
            Some("RESTORE POINT FROM 'noop://log_backup' FULL_BACKUP_STORAGE = 'noop://full_log'"),
        ),
        (
            "restore point from 'noop://log_backup' full_backup_storage='noop://full_log' restored_ts='20230123'",
            Some("RESTORE POINT FROM 'noop://log_backup' FULL_BACKUP_STORAGE = 'noop://full_log' RESTORED_TS = '20230123'"),
        ),
        (
            "restore point from 'noop://log_backup' full_backup_storage='noop://full_log' start_ts='20230101' restored_ts='20230123'",
            Some("RESTORE POINT FROM 'noop://log_backup' FULL_BACKUP_STORAGE = 'noop://full_log' START_TS = '20230101' RESTORED_TS = '20230123'"),
        ),
    ];

    assert_eq!(cases.len(), 43, "Go source row count drifted");
    for (sql, expected) in cases {
        match expected {
            Some(expected) => assert_eq!(r(sql), expected, "{sql}"),
            None => assert!(parse(sql).is_err(), "{sql}"),
        }
    }
}

#[test]
fn test_brie_secure_text() {
    for (sql, expected) in [
        (
            "restore database * from 'local:///tmp/br01' snapshot = 23333",
            "RESTORE DATABASE * FROM 'local:///tmp/br01' SNAPSHOT = 23333",
        ),
        (
            "backup database * to 's3://bucket/prefix?region=us-west-2'",
            "BACKUP DATABASE * TO 's3://bucket/prefix?region=us-west-2'",
        ),
        (
            "backup database * to 's3://bucket/prefix?access-key=abcdefghi&secret-access-key=123&force-path-style=true'",
            "BACKUP DATABASE * TO 's3://bucket/prefix?access-key=xxxxxx&force-path-style=true&secret-access-key=xxxxxx'",
        ),
        (
            "backup database * to 'gcs://bucket/prefix?access-key=irrelevant&credentials-file=/home/user/secrets.txt'",
            "BACKUP DATABASE * TO 'gcs://bucket/prefix?credentials-file=xxxxxx'",
        ),
        (
            r##"backup database * to 's3://bucket/prefix?sse-kms-context={"tenant":"#context-value"}'"##,
            "BACKUP DATABASE * TO 's3://bucket/prefix'",
        ),
        (
            r#"backup database * to 's3://bucket/prefix?sse=aws:kms&sse-kms-context={"tenant":"a&private-context-value"}'"#,
            "BACKUP DATABASE * TO 's3://bucket/prefix'",
        ),
        (
            r#"backup database * to 's3://bucket/prefix?sse-kms-context={"tenant":"a&region=private-context-value"}'"#,
            "BACKUP DATABASE * TO 's3://bucket/prefix'",
        ),
        (
            r#"backup database * to 's3://bucket/prefix?sse=aws:kms&sse-kms-context={"tenant":"a;x&private-context-value"}'"#,
            "BACKUP DATABASE * TO 's3://bucket/prefix'",
        ),
        (
            "backup database * to 's3://bucket/%zz?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D'",
            "BACKUP DATABASE * TO '(invalid URL)'",
        ),
        (
            "backup database * to 'azure://container/prefix?account-name=acct&endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsig%3Dsecret&sas-token=token'",
            "BACKUP DATABASE * TO 'azure://container/prefix?account-name=acct&endpoint=xxxxxx&sas-token=xxxxxx'",
        ),
        (
            "backup database * to 's3://user:pass@bucket/prefix?region=us-west-2'",
            "BACKUP DATABASE * TO 's3://bucket/prefix?region=us-west-2'",
        ),
        (
            "backup database * to 'azure://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG'",
            "BACKUP DATABASE * TO 'azure://c/p?account-name=a&sas-token=xxxxxx'",
        ),
    ] {
        let statement = parse(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
        let Stmt::Admin(admin) = statement else {
            panic!("{sql}: expected admin statement");
        };
        let tidb_ast::AdminStmt::Brie(brie) = admin.as_ref() else {
            panic!("{sql}: expected BRIE statement");
        };
        assert_eq!(brie.secure_text(), expected, "{sql}");
    }
}

#[test]
fn test_add_query_watch_stmt_restore() {
    for (sql, expected) in [
        (
            "QUERY WATCH ADD ACTION KILL SQL TEXT EXACT TO 'select * from test.t2'",
            "QUERY WATCH ADD ACTION = KILL SQL TEXT EXACT TO _UTF8MB4'select * from test.t2'",
        ),
        (
            "QUERY WATCH ADD RESOURCE GROUP rg1 SQL TEXT SIMILAR TO 'select * from test.t2'",
            "QUERY WATCH ADD RESOURCE GROUP `rg1` SQL TEXT SIMILAR TO _UTF8MB4'select * from test.t2'",
        ),
        (
            "QUERY WATCH ADD RESOURCE GROUP rg1 ACTION COOLDOWN PLAN DIGEST 'd08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57'",
            "QUERY WATCH ADD RESOURCE GROUP `rg1` ACTION = COOLDOWN PLAN DIGEST _UTF8MB4'd08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57'",
        ),
        (
            "QUERY WATCH ADD ACTION SWITCH_GROUP(rg1) SQL TEXT EXACT TO 'select * from test.t1'",
            "QUERY WATCH ADD ACTION = SWITCH_GROUP(`rg1`) SQL TEXT EXACT TO _UTF8MB4'select * from test.t1'",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

#[test]
fn test_compact_table_stmt_restore() {
    for (sql, expected) in [
        (
            "alter table abc compact tiflash replica",
            "ALTER TABLE `abc` COMPACT TIFLASH REPLICA",
        ),
        ("alter table abc compact", "ALTER TABLE `abc` COMPACT"),
        (
            "alter table test.abc compact",
            "ALTER TABLE `test`.`abc` COMPACT",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

/// Exact restore table from `pkg/parser/parser_test.go::TestPlanReplayer`.
#[test]
fn test_plan_replayer() {
    let cases = [
        (
            "PLAN REPLAYER DUMP EXPLAIN SELECT a FROM t",
            "PLAN REPLAYER DUMP EXPLAIN SELECT `a` FROM `t`",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN SELECT * FROM t WHERE a > 10",
            "PLAN REPLAYER DUMP EXPLAIN SELECT * FROM `t` WHERE `a`>10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SELECT * FROM t WHERE a > 10",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SELECT * FROM `t` WHERE `a`>10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE a > 10 and t < 1 ORDER BY t LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE `a`>10 AND `t`<1 ORDER BY `t` LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY WHERE a > 10 and t < 1 ORDER BY t LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY WHERE `a`>10 AND `t`<1 ORDER BY `t` LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE a > 10 and t < 1 LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE `a`>10 AND `t`<1 LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY WHERE a > 10 and t < 1 LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY WHERE `a`>10 AND `t`<1 LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY LIMIT 10",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY LIMIT 10",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY",
            "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SLOW QUERY",
        ),
        (
            "PLAN REPLAYER LOAD '/tmp/sdfaalskdjf.zip'",
            "PLAN REPLAYER LOAD '/tmp/sdfaalskdjf.zip'",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN 'sql.txt'",
            "PLAN REPLAYER DUMP EXPLAIN 'sql.txt'",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE 'sql.txt'",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE 'sql.txt'",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ('SELECT * FROM t1')",
            "PLAN REPLAYER DUMP EXPLAIN ('SELECT * FROM t1')",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ( 'SELECT * FROM t1' , 'SELECT * FROM t2' )",
            "PLAN REPLAYER DUMP EXPLAIN ('SELECT * FROM t1', 'SELECT * FROM t2')",
        ),
        (
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE ('SELECT * FROM t1', 'SELECT * FROM t2 WHERE id = 1')",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE ('SELECT * FROM t1', 'SELECT * FROM t2 WHERE id = 1')",
        ),
        (
            "PLAN REPLAYER CAPTURE '123' '123'",
            "PLAN REPLAYER CAPTURE '123' '123'",
        ),
        (
            "PLAN REPLAYER CAPTURE REMOVE '123' '123'",
            "PLAN REPLAYER CAPTURE REMOVE '123' '123'",
        ),
    ];
    assert_eq!(cases.len(), 19, "Go source row count drifted");
    for (sql, expected) in cases {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

#[test]
fn test_plan_replayer_stmt_restore() {
    for (sql, expected) in [
        (
            "plan replayer dump with stats as of timestamp '2023-06-28 12:34:00' explain select * from t where a > 10",
            "PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP _UTF8MB4'2023-06-28 12:34:00' EXPLAIN SELECT * FROM `t` WHERE `a`>10",
        ),
        (
            "plan replayer dump explain analyze select * from t where a > 10",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE SELECT * FROM `t` WHERE `a`>10",
        ),
        (
            "plan replayer dump with stats as of timestamp 12345 explain analyze select * from t where a > 10",
            "PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP 12345 EXPLAIN ANALYZE SELECT * FROM `t` WHERE `a`>10",
        ),
        (
            "plan replayer dump explain analyze 'test'",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE 'test'",
        ),
        (
            "plan replayer dump with stats as of timestamp '12345' explain analyze 'test2'",
            "PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP _UTF8MB4'12345' EXPLAIN ANALYZE 'test2'",
        ),
        (
            "plan replayer dump explain ('SELECT * FROM t1', 'SELECT * FROM t2')",
            "PLAN REPLAYER DUMP EXPLAIN ('SELECT * FROM t1', 'SELECT * FROM t2')",
        ),
        (
            "plan replayer dump explain analyze ('SELECT * FROM t1')",
            "PLAN REPLAYER DUMP EXPLAIN ANALYZE ('SELECT * FROM t1')",
        ),
        (
            "plan replayer capture '123' '123'",
            "PLAN REPLAYER CAPTURE '123' '123'",
        ),
        (
            "plan replayer capture remove '123' '123'",
            "PLAN REPLAYER CAPTURE REMOVE '123' '123'",
        ),
        (
            "plan replayer load '/tmp/sdfaalskdjf.zip'",
            "PLAN REPLAYER LOAD '/tmp/sdfaalskdjf.zip'",
        ),
    ] {
        assert_eq!(r(sql), expected, "{sql}");
    }
}

/// Top-level dispatch for the complete
/// `admin_query_parser.go::parseSlowQueryStmt` production.
#[test]
fn top_level_slow_query_uses_plan_replayer_container() {
    assert_eq!(r("slow query"), "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY");
    assert_eq!(
        r("slow query where a=1 order by b limit 2"),
        "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE `a`=1 ORDER BY `b` LIMIT 2"
    );
    assert_eq!(
        r("plan replayer dump explain slow query where a=1 order by b limit 2"),
        "PLAN REPLAYER DUMP EXPLAIN SLOW QUERY WHERE `a`=1 ORDER BY `b` LIMIT 2"
    );
}

/// Go `ast.TestRedactURL` (Go master's table and leak checks).
#[test]
fn test_redact_url() {
    let leaks = [
        "s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?Access_Key=FAKE_AST_AK&secret_access_key=FAKE_AST_SK&other-key=benign",
        "azure://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?SAS_Token=FAKE_AST_SAS&account-name=benign",
        "s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path%zz?access-key=FAKE_AST_AK&secret-access-key=FAKE_AST_SK",
        "azure://bucket/path?account-name=benign&sas-token=sv=2020-08-04&sig=FAKE_AST_SAS&FAKE_AST_SK",
        "s3://bucket/path?region=us-east-1&new-secret=FAKE_AST_SK&FAKE_AST_AK=unknown",
        "s3://bucket/path?endpoint=https%3A%2F%2FFAKE_AST_USER%3AFAKE_AST_PASS%40host%2F%3Fsig%3DFAKE_AST_SK",
        r#"s3://bucket/path?sse-kms-context={"a":"x&region=FAKE_AST_SK"}"#,
    ];
    let cases = [
        ("", ""),
        (":", ":"),
        ("s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path%zz?access-key=FAKE_AST_AK", tidb_ast::INVALID_URL_PLACEHOLDER),
        ("s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?Access_Key=FAKE_AST_AK&other-key=benign", "s3://bucket/path?Access_Key=xxxxxx"),
        ("azure://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?SAS_Token=FAKE_AST_SAS&account-name=benign", "azure://bucket/path?SAS_Token=xxxxxx&account-name=benign"),
        ("~/file", "~/file"),
        ("/data/my files/100%off#name", "/data/my files/100%off#name"),
        ("s3://bucket/%zz?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D", "(invalid URL)"),
        ("gs://bucket/file", "gs://bucket/file"),
        ("gs://bucket/file?storage-class=NEARLINE&predefined-acl=private&unknown=secret", "gs://bucket/file?predefined-acl=private&storage-class=NEARLINE"),
        ("gcs://bucket/file?storage-class=COLDLINE&predefined-acl=private&credentials-file=secret", "gcs://bucket/file?credentials-file=xxxxxx&predefined-acl=private&storage-class=COLDLINE"),
        ("GS://user:pass@bucket/file?Credentials_File=first-secret&Credentials_File=second-secret&EndPoint=https%3A%2F%2Fuser%3Apass%40host%2F%3Fsig%3Dsecret#fragment", "gs://bucket/file?Credentials_File=xxxxxx&EndPoint=xxxxxx"),
        ("gcs://bucket/file?endpoint=first-secret&endpoint=second-secret&storage-class=STANDARD", "gcs://bucket/file?endpoint=xxxxxx&storage-class=STANDARD"),
        ("gs://bucket/file?access-key=123", "gs://bucket/file"),
        ("gs://bucket/file?secret-access-key=123", "gs://bucket/file"),
        ("gcs://user:pass@bucket/file?credentials-file=secret#fragment", "gcs://bucket/file?credentials-file=xxxxxx"),
        ("file:///tmp/backup?token=secret#fragment", "file:///tmp/backup"),
        ("local:///tmp/backup?token=secret#fragment", "local:///tmp/backup"),
        ("hdfs://user:pass@host/backup?token=secret#fragment", "hdfs://host/backup"),
        ("noop:///?token=secret#fragment", "noop:///"),
        ("https://user:pass@host/backup?token=secret#fragment", "https://host/backup"),
        ("/tmp/backup?token=secret#fragment", "/tmp/backup"),
        ("gcs://bucket/file?token=secret%zz", "gcs://bucket/file"),
        ("GCS://bucket/file#fragment", "gcs://bucket/file"),
        ("gcs://bucket/file?", "gcs://bucket/file"),
        ("local:///tmp/backup?", "local:///tmp/backup"),
        ("s3://bucket/file", "s3://bucket/file"),
        ("s3://bucket/file?other-key=123", "s3://bucket/file"),
        ("s3://bucket/file?acl=private&force-path-style=true&provider=aws&region=us-east-1&sse=AES256&storage-class=STANDARD", "s3://bucket/file?acl=private&force-path-style=true&provider=aws&region=us-east-1&sse=AES256&storage-class=STANDARD"),
        ("ks3://bucket/file?region=us-east-1&unknown-key=secret", "ks3://bucket/file?region=us-east-1"),
        ("oss://bucket/file?provider=alibaba&access-key-typo=secret", "oss://bucket/file?provider=alibaba"),
        ("azure://container/file?account-name=a&unknown-key=secret", "azure://container/file?account-name=a"),
        ("azblob://container/file?access-tier=Hot&secret-name&%73ig=secret", "azblob://container/file?access-tier=Hot"),
        ("S3://bucket/file?Region=us-east-1&Force_Path_Style=true&Region=us-west-2&unknown=secret", "s3://bucket/file?Force_Path_Style=true&Region=us-east-1&Region=us-west-2"),
        ("s3://bucket/file?region=us-east-1&session-token=secret&session-token=another#fragment-secret", "s3://bucket/file?region=us-east-1&session-token=xxxxxx"),
        ("s3://bucket/file?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D", "s3://bucket/file?sse-kms-context=xxxxxx"),
        (r##"s3://bucket/file?sse-kms-context={"tenant":"#context-value"}"##, "s3://bucket/file"),
        (r#"s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a&private-context-value"}"#, "s3://bucket/file"),
        (r#"s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"x&y"}"#, "s3://bucket/file"),
        (r#"s3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}"#, "s3://bucket/file"),
        (r#"ks3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}"#, "ks3://bucket/file"),
        (r#"oss://bucket/file?SSE_KMS_CONTEXT={"a":"x&provider=private-context-value"}"#, "oss://bucket/file"),
        (r#"s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a;x&private-context-value"}"#, "s3://bucket/file"),
        (r#"s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a%zz&private-context-value"}"#, "s3://bucket/file"),
        ("s3://bucket/file?SSE_KMS_CONTEXT=%7B%7D&SSE_KMS_CONTEXT=%7B%22a%22%3A%22b%22%7D", "s3://bucket/file?SSE_KMS_CONTEXT=xxxxxx"),
        (r#"s3://bucket/file?sse-kms-context=%7B%7D&sse-kms-context={"a":"x&region=private-context-value"}"#, "s3://bucket/file"),
        (r#"s3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}&sse-kms-context=%7B%7D"#, "s3://bucket/file"),
        (r#"s3://bucket/file?sse-kms-context=%7B%7D&SSE_KMS_CONTEXT={"a":"x&region=private-context-value"}"#, "s3://bucket/file"),
        ("s3://bucket/file?sse-kms-context=%7B%22a%22%3A%22x%26region%3Dprivate-context-value%22%7D&region=us-east-1", "s3://bucket/file?region=us-east-1&sse-kms-context=xxxxxx"),
        ("s3://bucket/file?access-key=123", "s3://bucket/file?access-key=xxxxxx"),
        ("s3://bucket/file?secret-access-key=123", "s3://bucket/file?secret-access-key=xxxxxx"),
        ("s3://bucket/file?external-id=tenant-123&role-arn=role&profile=default", "s3://bucket/file?external-id=tenant-123&profile=default&role-arn=role"),
        ("ks3://bucket/file?access-key=123", "ks3://bucket/file?access-key=xxxxxx"),
        ("ks3://bucket/file?secret-access-key=123", "ks3://bucket/file?secret-access-key=xxxxxx"),
        ("oss://bucket/file?access-key=123", "oss://bucket/file?access-key=xxxxxx"),
        ("oss://bucket/file?secret-access-key=123", "oss://bucket/file?secret-access-key=xxxxxx"),
        ("s3://bucket/file?access_key=123", "s3://bucket/file?access_key=xxxxxx"),
        ("s3://bucket/file?secret_access_key=123", "s3://bucket/file?secret_access_key=xxxxxx"),
        ("azure://bucket/file?sas-token=123", "azure://bucket/file?sas-token=xxxxxx"),
        ("azure://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG", "azure://c/p?account-name=a&sas-token=xxxxxx"),
        ("azblob://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG", "azblob://c/p?account-name=a&sas-token=xxxxxx"),
        ("azblob://container/file?sas-token=123", "azblob://container/file?sas-token=xxxxxx"),
        ("azure://container/file?account-name=test&sas_token=123", "azure://container/file?account-name=test&sas_token=xxxxxx"),
        ("azure://container/file?account-name=test&account-key=123", "azure://container/file?account-key=xxxxxx&account-name=test"),
        ("azure://container/file?access-tier=Hot&account-name=test&encryption-scope=scope", "azure://container/file?access-tier=Hot&account-name=test&encryption-scope=scope"),
        ("azblob://container/file?encryption-key=123", "azblob://container/file?encryption-key=xxxxxx"),
        ("azure://container/file?account_key=123&encryption_key=456", "azure://container/file?account_key=xxxxxx&encryption_key=xxxxxx"),
        ("azure://container/file?account-name=acct&endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsv%3D2023-11-03%26sig%3Dsecret&sas-token=token", "azure://container/file?account-name=acct&endpoint=xxxxxx&sas-token=xxxxxx"),
        ("azblob://container/file?EndPoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsig%3Dsecret&access-tier=Hot", "azblob://container/file?EndPoint=xxxxxx&access-tier=Hot"),
        ("azure://container/file?endpoint=https%3A%2F%2Facct.blob.core.windows.net", "azure://container/file?endpoint=xxxxxx"),
        ("azure://container/file?endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%25zz%3Fsig%3Dsecret", "azure://container/file?endpoint=xxxxxx"),
        ("azblob://container/file?endpoint=first-secret&endpoint=second-secret", "azblob://container/file?endpoint=xxxxxx"),
        ("s3://bucket/file?endpoint=https%3A%2F%2Fs3.example.com", "s3://bucket/file?endpoint=xxxxxx"),
        ("ks3://bucket/file?endpoint=https%3A%2F%2Fuser%3Apass%40host%2F%3Fsig%3Dsecret", "ks3://bucket/file?endpoint=xxxxxx"),
        ("oss://bucket/file?EndPoint=first-secret&EndPoint=second-secret", "oss://bucket/file?EndPoint=xxxxxx"),
        ("s3://user:pass@b/p?region=r", "s3://b/p?region=r"),
        ("gs://user:pass@bucket/file", "gs://bucket/file"),
    ];
    for raw in leaks {
        let output = tidb_ast::redact_url(raw);
        for secret in [
            "FAKE_AST_USER",
            "FAKE_AST_PASS",
            "FAKE_AST_AK",
            "FAKE_AST_SK",
            "FAKE_AST_SAS",
        ] {
            assert!(!output.contains(secret), "{raw} -> {output}");
        }
    }
    for (input, expected) in cases {
        assert_eq!(tidb_ast::redact_url(input), expected, "{input}");
    }
}

#[test]
fn test_set_pwd_stmt_secure_text() {
    use tidb_ast::{SetPasswordStmt, UserSpec};

    for (statement, expected) in [
        (
            SetPasswordStmt {
                user: None,
                password: "x".to_string(),
                retain_current_password: false,
            },
            "set password",
        ),
        (
            SetPasswordStmt {
                user: None,
                password: "x".to_string(),
                retain_current_password: true,
            },
            "set password RETAIN CURRENT PASSWORD",
        ),
        (
            SetPasswordStmt {
                user: Some(UserSpec {
                    current_user: false,
                    user: "u".to_string(),
                    host: "%".to_string(),
                }),
                password: "x".to_string(),
                retain_current_password: false,
            },
            "set password for user u@%",
        ),
        (
            SetPasswordStmt {
                user: Some(UserSpec {
                    current_user: false,
                    user: "u".to_string(),
                    host: "%".to_string(),
                }),
                password: "x".to_string(),
                retain_current_password: true,
            },
            "set password for user u@% RETAIN CURRENT PASSWORD",
        ),
    ] {
        assert_eq!(statement.secure_text(), expected);
    }
}
