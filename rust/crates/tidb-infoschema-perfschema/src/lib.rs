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

//! Go `pkg/infoschema/perfschema`: the `performance_schema` tables. Go builds
//! each one from its `CREATE TABLE` text (`const.go`) when the package
//! initializes and serves it as a virtual table under the id `tableIDMap`
//! gives it; this builds the same text into every catalog's
//! `performance_schema` database the same way, so `SHOW TABLES`, `DESCRIBE`
//! and `information_schema.tables` answer from the objects themselves.
//!
//! Most tables hold no rows in Go either. The ones Go fills
//! (`session_variables`, `events_statements_summary_by_digest`, ...) get
//! their rows per statement, as the `information_schema` tables do.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod tables;

use tidb_hack::GoCaseCompare;
use tidb_infoschema::SessionExtendedInfoSchema;

/// The database name Go registers these tables under.
pub const PERFORMANCE_SCHEMA: &str = "performance_schema";

/// Go `autoid.PerformanceSchemaDBID` (`SystemSchemaIDFlag | 10000`).
pub const PERFORMANCE_SCHEMA_DB_ID: i64 = (1 << 62) | 10000;

/// Go `perfSchemaTables` in its own order: each table's name, its
/// `tableIDMap` offset from [`PERFORMANCE_SCHEMA_DB_ID`], and the
/// `CREATE TABLE` text Go builds it from (`const.go`, verbatim).
pub const TABLES: &[(&str, i64, &str)] = &[
    (
        "global_status",
        1,
        r#"CREATE TABLE performance_schema.global_status (VARIABLE_NAME VARCHAR(64) not null,VARIABLE_VALUE VARCHAR(1024));"#,
    ),
    (
        "global_variables",
        34,
        r#"CREATE TABLE performance_schema.global_variables (VARIABLE_NAME varchar(64) NOT NULL,VARIABLE_VALUE varchar(1024) DEFAULT NULL);"#,
    ),
    (
        "session_account_connect_attrs",
        33,
        r#"CREATE TABLE IF NOT EXISTS session_account_connect_attrs (PROCESSLIST_ID bigint unsigned NOT NULL,ATTR_NAME varchar(32) COLLATE utf8mb4_bin NOT NULL,ATTR_VALUE varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,ORDINAL_POSITION int DEFAULT NULL);"#,
    ),
    (
        "session_connect_attrs",
        32,
        r#"CREATE TABLE IF NOT EXISTS session_connect_attrs (PROCESSLIST_ID bigint unsigned NOT NULL,ATTR_NAME varchar(32) COLLATE utf8mb4_bin NOT NULL,ATTR_VALUE varchar(1024) COLLATE utf8mb4_bin DEFAULT NULL,ORDINAL_POSITION int DEFAULT NULL);"#,
    ),
    (
        "session_status",
        2,
        r#"CREATE TABLE performance_schema.session_status (VARIABLE_NAME VARCHAR(64) not null,VARIABLE_VALUE VARCHAR(1024));"#,
    ),
    (
        "setup_actors",
        3,
        r#"CREATE TABLE if not exists performance_schema.setup_actors (HOST			CHAR(60) NOT NULL  DEFAULT '%',USER			CHAR(32) NOT NULL  DEFAULT '%',ROLE			CHAR(16) NOT NULL  DEFAULT '%',ENABLED		ENUM('YES','NO') NOT NULL  DEFAULT 'YES',HISTORY		ENUM('YES','NO') NOT NULL  DEFAULT 'YES');"#,
    ),
    (
        "setup_objects",
        4,
        r#"CREATE TABLE if not exists performance_schema.setup_objects (OBJECT_TYPE		ENUM('EVENT','FUNCTION','TABLE') NOT NULL  DEFAULT 'TABLE',OBJECT_SCHEMA		VARCHAR(64)  DEFAULT '%',OBJECT_NAME		VARCHAR(64) NOT NULL  DEFAULT '%',ENABLED		ENUM('YES','NO') NOT NULL  DEFAULT 'YES',TIMED			ENUM('YES','NO') NOT NULL  DEFAULT 'YES');"#,
    ),
    (
        "setup_instruments",
        5,
        r#"CREATE TABLE if not exists performance_schema.setup_instruments (NAME			VARCHAR(128) NOT NULL,ENABLED		ENUM('YES','NO') NOT NULL,TIMED			ENUM('YES','NO') NOT NULL);"#,
    ),
    (
        "setup_consumers",
        6,
        r#"CREATE TABLE if not exists performance_schema.setup_consumers (NAME			VARCHAR(64) NOT NULL,ENABLED			ENUM('YES','NO') NOT NULL);"#,
    ),
    (
        "events_statements_current",
        7,
        r#"CREATE TABLE if not exists performance_schema.events_statements_current (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,LOCK_TIME		BIGINT(20) UNSIGNED NOT NULL,SQL_TEXT		LONGTEXT,DIGEST			VARCHAR(32),DIGEST_TEXT		LONGTEXT,CURRENT_SCHEMA	VARCHAR(64),OBJECT_TYPE		VARCHAR(64),OBJECT_SCHEMA	VARCHAR(64),OBJECT_NAME		VARCHAR(64),OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,MYSQL_ERRNO		INT(11),RETURNED_SQLSTATE	VARCHAR(5),MESSAGE_TEXT	VARCHAR(128),ERRORS			BIGINT(20) UNSIGNED NOT NULL,WARNINGS		BIGINT(20) UNSIGNED NOT NULL,ROWS_AFFECTED	BIGINT(20) UNSIGNED NOT NULL,ROWS_SENT		BIGINT(20) UNSIGNED NOT NULL,ROWS_EXAMINED	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_DISK_TABLES	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_TABLES		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_JOIN		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_RANGE_JOIN	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE_CHECK		BIGINT(20) UNSIGNED NOT NULL,SELECT_SCAN		BIGINT(20) UNSIGNED NOT NULL,SORT_MERGE_PASSES		BIGINT(20) UNSIGNED NOT NULL,SORT_RANGE		BIGINT(20) UNSIGNED NOT NULL,SORT_ROWS		BIGINT(20) UNSIGNED NOT NULL,SORT_SCAN		BIGINT(20) UNSIGNED NOT NULL,NO_INDEX_USED	BIGINT(20) UNSIGNED NOT NULL,NO_GOOD_INDEX_USED		BIGINT(20) UNSIGNED NOT NULL,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'),NESTING_EVENT_LEVEL		INT(11));"#,
    ),
    (
        "events_statements_history",
        8,
        r#"CREATE TABLE if not exists performance_schema.events_statements_history (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID		BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,LOCK_TIME		BIGINT(20) UNSIGNED NOT NULL,SQL_TEXT		LONGTEXT,DIGEST			VARCHAR(32),DIGEST_TEXT		LONGTEXT,CURRENT_SCHEMA 	VARCHAR(64),OBJECT_TYPE		VARCHAR(64),OBJECT_SCHEMA	VARCHAR(64),OBJECT_NAME		VARCHAR(64),OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,MYSQL_ERRNO		INT(11),RETURNED_SQLSTATE		VARCHAR(5),MESSAGE_TEXT	VARCHAR(128),ERRORS			BIGINT(20) UNSIGNED NOT NULL,WARNINGS		BIGINT(20) UNSIGNED NOT NULL,ROWS_AFFECTED	BIGINT(20) UNSIGNED NOT NULL,ROWS_SENT		BIGINT(20) UNSIGNED NOT NULL,ROWS_EXAMINED	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_DISK_TABLES	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_TABLES		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_JOIN		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_RANGE_JOIN	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE_CHECK		BIGINT(20) UNSIGNED NOT NULL,SELECT_SCAN		BIGINT(20) UNSIGNED NOT NULL,SORT_MERGE_PASSES		BIGINT(20) UNSIGNED NOT NULL,SORT_RANGE		BIGINT(20) UNSIGNED NOT NULL,SORT_ROWS		BIGINT(20) UNSIGNED NOT NULL,SORT_SCAN		BIGINT(20) UNSIGNED NOT NULL,NO_INDEX_USED	BIGINT(20) UNSIGNED NOT NULL,NO_GOOD_INDEX_USED		BIGINT(20) UNSIGNED NOT NULL,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'),NESTING_EVENT_LEVEL		INT(11));"#,
    ),
    (
        "events_statements_history_long",
        9,
        r#"CREATE TABLE if not exists performance_schema.events_statements_history_long (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,LOCK_TIME		BIGINT(20) UNSIGNED NOT NULL,SQL_TEXT		LONGTEXT,DIGEST			VARCHAR(32),DIGEST_TEXT		LONGTEXT,CURRENT_SCHEMA	VARCHAR(64),OBJECT_TYPE		VARCHAR(64),OBJECT_SCHEMA	VARCHAR(64),OBJECT_NAME		VARCHAR(64),OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,MYSQL_ERRNO		INT(11),RETURNED_SQLSTATE		VARCHAR(5),MESSAGE_TEXT	VARCHAR(128),ERRORS			BIGINT(20) UNSIGNED NOT NULL,WARNINGS		BIGINT(20) UNSIGNED NOT NULL,ROWS_AFFECTED	BIGINT(20) UNSIGNED NOT NULL,ROWS_SENT		BIGINT(20) UNSIGNED NOT NULL,ROWS_EXAMINED	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_DISK_TABLES	BIGINT(20) UNSIGNED NOT NULL,CREATED_TMP_TABLES		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_JOIN		BIGINT(20) UNSIGNED NOT NULL,SELECT_FULL_RANGE_JOIN	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE	BIGINT(20) UNSIGNED NOT NULL,SELECT_RANGE_CHECK		BIGINT(20) UNSIGNED NOT NULL,SELECT_SCAN		BIGINT(20) UNSIGNED NOT NULL,SORT_MERGE_PASSES		BIGINT(20) UNSIGNED NOT NULL,SORT_RANGE		BIGINT(20) UNSIGNED NOT NULL,SORT_ROWS		BIGINT(20) UNSIGNED NOT NULL,SORT_SCAN		BIGINT(20) UNSIGNED NOT NULL,NO_INDEX_USED	BIGINT(20) UNSIGNED NOT NULL,NO_GOOD_INDEX_USED		BIGINT(20) UNSIGNED NOT NULL,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'),NESTING_EVENT_LEVEL		INT(11));"#,
    ),
    (
        "prepared_statements_instances",
        10,
        r#"CREATE TABLE if not exists performance_schema.prepared_statements_instances (OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED NOT NULL,STATEMENT_ID	BIGINT(20) UNSIGNED NOT NULL,STATEMENT_NAME	VARCHAR(64),SQL_TEXT		LONGTEXT NOT NULL,OWNER_THREAD_ID	BIGINT(20) UNSIGNED NOT NULL,OWNER_EVENT_ID	BIGINT(20) UNSIGNED NOT NULL,OWNER_OBJECT_TYPE		ENUM('EVENT','FUNCTION','TABLE'),OWNER_OBJECT_SCHEMA		VARCHAR(64),OWNER_OBJECT_NAME		VARCHAR(64),TIMER_PREPARE	BIGINT(20) UNSIGNED NOT NULL,COUNT_REPREPARE	BIGINT(20) UNSIGNED NOT NULL,COUNT_EXECUTE	BIGINT(20) UNSIGNED NOT NULL,SUM_TIMER_EXECUTE		BIGINT(20) UNSIGNED NOT NULL,MIN_TIMER_EXECUTE		BIGINT(20) UNSIGNED NOT NULL,AVG_TIMER_EXECUTE		BIGINT(20) UNSIGNED NOT NULL,MAX_TIMER_EXECUTE		BIGINT(20) UNSIGNED NOT NULL,SUM_LOCK_TIME	BIGINT(20) UNSIGNED NOT NULL,SUM_ERRORS		BIGINT(20) UNSIGNED NOT NULL,SUM_WARNINGS	BIGINT(20) UNSIGNED NOT NULL,		SUM_ROWS_AFFECTED		BIGINT(20) UNSIGNED NOT NULL,SUM_ROWS_SENT	BIGINT(20) UNSIGNED NOT NULL,SUM_ROWS_EXAMINED		BIGINT(20) UNSIGNED NOT NULL,SUM_CREATED_TMP_DISK_TABLES	BIGINT(20) UNSIGNED NOT NULL,SUM_CREATED_TMP_TABLES	BIGINT(20) UNSIGNED NOT NULL,SUM_SELECT_FULL_JOIN	BIGINT(20) UNSIGNED NOT NULL,SUM_SELECT_FULL_RANGE_JOIN	BIGINT(20) UNSIGNED NOT NULL,SUM_SELECT_RANGE		BIGINT(20) UNSIGNED NOT NULL,SUM_SELECT_RANGE_CHECK	BIGINT(20) UNSIGNED NOT NULL,SUM_SELECT_SCAN	BIGINT(20) UNSIGNED NOT NULL,SUM_SORT_MERGE_PASSES	BIGINT(20) UNSIGNED NOT NULL,SUM_SORT_RANGE	BIGINT(20) UNSIGNED NOT NULL,SUM_SORT_ROWS	BIGINT(20) UNSIGNED NOT NULL,SUM_SORT_SCAN	BIGINT(20) UNSIGNED NOT NULL,SUM_NO_INDEX_USED		BIGINT(20) UNSIGNED NOT NULL,SUM_NO_GOOD_INDEX_USED	BIGINT(20) UNSIGNED NOT NULL);"#,
    ),
    (
        "events_transactions_current",
        11,
        r#"CREATE TABLE if not exists performance_schema.events_transactions_current (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,STATE			ENUM('ACTIVE','COMMITTED','ROLLED BACK'),TRX_ID			BIGINT(20) UNSIGNED,GTID			VARCHAR(64),XID_FORMAT_ID	INT(11),XID_GTRID		VARCHAR(130),XID_BQUAL		VARCHAR(130),XA_STATE		VARCHAR(64),SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,ACCESS_MODE		ENUM('READ ONLY','READ WRITE'),ISOLATION_LEVEL	VARCHAR(64),AUTOCOMMIT		ENUM('YES','NO') NOT NULL,NUMBER_OF_SAVEPOINTS	BIGINT(20) UNSIGNED,NUMBER_OF_ROLLBACK_TO_SAVEPOINT	BIGINT(20) UNSIGNED,NUMBER_OF_RELEASE_SAVEPOINT		BIGINT(20) UNSIGNED,OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "events_transactions_history",
        12,
        r#"CREATE TABLE if not exists performance_schema.events_transactions_history (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,STATE			ENUM('ACTIVE','COMMITTED','ROLLED BACK'),TRX_ID			BIGINT(20) UNSIGNED,GTID			VARCHAR(64),XID_FORMAT_ID	INT(11),XID_GTRID		VARCHAR(130),XID_BQUAL		VARCHAR(130),XA_STATE		VARCHAR(64),SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,ACCESS_MODE		ENUM('READ ONLY','READ WRITE'),ISOLATION_LEVEL	VARCHAR(64),AUTOCOMMIT		ENUM('YES','NO') NOT NULL,NUMBER_OF_SAVEPOINTS	BIGINT(20) UNSIGNED,NUMBER_OF_ROLLBACK_TO_SAVEPOINT	BIGINT(20) UNSIGNED,NUMBER_OF_RELEASE_SAVEPOINT		BIGINT(20) UNSIGNED,OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "events_transactions_history_long",
        13,
        r#"CREATE TABLE if not exists performance_schema.events_transactions_history_long (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,STATE			ENUM('ACTIVE','COMMITTED','ROLLED BACK'),TRX_ID			BIGINT(20) UNSIGNED,GTID			VARCHAR(64),XID_FORMAT_ID	INT(11),XID_GTRID		VARCHAR(130),XID_BQUAL		VARCHAR(130),XA_STATE		VARCHAR(64),SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,ACCESS_MODE		ENUM('READ ONLY','READ WRITE'),ISOLATION_LEVEL	VARCHAR(64),AUTOCOMMIT		ENUM('YES','NO') NOT NULL,NUMBER_OF_SAVEPOINTS	BIGINT(20) UNSIGNED,NUMBER_OF_ROLLBACK_TO_SAVEPOINT	BIGINT(20) UNSIGNED,NUMBER_OF_RELEASE_SAVEPOINT		BIGINT(20) UNSIGNED,OBJECT_INSTANCE_BEGIN	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "session_variables",
        31,
        r#"CREATE TABLE IF NOT EXISTS session_variables (VARIABLE_NAME VARCHAR(64) NOT NULL,VARIABLE_VALUE VARCHAR(1024) NOT NULL);"#,
    ),
    (
        "events_stages_current",
        14,
        r#"CREATE TABLE if not exists performance_schema.events_stages_current (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,WORK_COMPLETED	BIGINT(20) UNSIGNED,WORK_ESTIMATED	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "events_stages_history",
        15,
        r#"CREATE TABLE if not exists performance_schema.events_stages_history (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,WORK_COMPLETED	BIGINT(20) UNSIGNED,WORK_ESTIMATED	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "events_stages_history_long",
        16,
        r#"CREATE TABLE if not exists performance_schema.events_stages_history_long (THREAD_ID		BIGINT(20) UNSIGNED NOT NULL,EVENT_ID		BIGINT(20) UNSIGNED NOT NULL,END_EVENT_ID	BIGINT(20) UNSIGNED,EVENT_NAME		VARCHAR(128) NOT NULL,SOURCE			VARCHAR(64),TIMER_START		BIGINT(20) UNSIGNED,TIMER_END		BIGINT(20) UNSIGNED,TIMER_WAIT		BIGINT(20) UNSIGNED,WORK_COMPLETED	BIGINT(20) UNSIGNED,WORK_ESTIMATED	BIGINT(20) UNSIGNED,NESTING_EVENT_ID		BIGINT(20) UNSIGNED,NESTING_EVENT_TYPE		ENUM('TRANSACTION','STATEMENT','STAGE'));"#,
    ),
    (
        "events_statements_summary_by_digest",
        17,
        r#"CREATE TABLE if not exists performance_schema.events_statements_summary_by_digest (SCHEMA_NAME varchar(64) DEFAULT NULL,DIGEST varchar(64) DEFAULT NULL,DIGEST_TEXT longtext,COUNT_STAR bigint unsigned NOT NULL,SUM_TIMER_WAIT bigint unsigned NOT NULL,MIN_TIMER_WAIT bigint unsigned NOT NULL,AVG_TIMER_WAIT bigint unsigned NOT NULL,MAX_TIMER_WAIT bigint unsigned NOT NULL,SUM_LOCK_TIME bigint unsigned NOT NULL,SUM_ERRORS bigint unsigned NOT NULL,SUM_WARNINGS bigint unsigned NOT NULL,SUM_ROWS_AFFECTED bigint unsigned NOT NULL,SUM_ROWS_SENT bigint unsigned NOT NULL,SUM_ROWS_EXAMINED bigint unsigned NOT NULL,SUM_CREATED_TMP_DISK_TABLES bigint unsigned NOT NULL,SUM_CREATED_TMP_TABLES bigint unsigned NOT NULL,SUM_SELECT_FULL_JOIN bigint unsigned NOT NULL,SUM_SELECT_FULL_RANGE_JOIN bigint unsigned NOT NULL,SUM_SELECT_RANGE bigint unsigned NOT NULL,SUM_SELECT_RANGE_CHECK bigint unsigned NOT NULL,SUM_SELECT_SCAN bigint unsigned NOT NULL,SUM_SORT_MERGE_PASSES bigint unsigned NOT NULL,SUM_SORT_RANGE bigint unsigned NOT NULL,SUM_SORT_ROWS bigint unsigned NOT NULL,SUM_SORT_SCAN bigint unsigned NOT NULL,SUM_NO_INDEX_USED bigint unsigned NOT NULL,SUM_NO_GOOD_INDEX_USED bigint unsigned NOT NULL,FIRST_SEEN timestamp(6) NOT NULL DEFAULT '0000-00-00 00:00:00.000000',LAST_SEEN timestamp(6) NOT NULL DEFAULT '0000-00-00 00:00:00.000000',PLAN_IN_CACHE bool NOT NULL,PLAN_CACHE_HITS bigint unsigned NOT NULL,PLAN_IN_BINDING bool NOT NULL,QUANTILE_95 bigint unsigned NOT NULL,QUANTILE_99 bigint unsigned NOT NULL,QUANTILE_999 bigint unsigned NOT NULL,QUERY_SAMPLE_TEXT longtext,QUERY_SAMPLE_SEEN timestamp(6) NOT NULL DEFAULT '0000-00-00 00:00:00.000000',QUERY_SAMPLE_TIMER_WAIT bigint unsigned NOT NULL,UNIQUE KEY `SCHEMA_NAME` (`SCHEMA_NAME`,`DIGEST`));"#,
    ),
    (
        "tidb_profile_cpu",
        18,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_cpu (FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tidb_profile_memory",
        19,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_memory (FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tidb_profile_mutex",
        20,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_mutex (FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tidb_profile_allocs",
        21,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_allocs (FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tidb_profile_block",
        22,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_block (FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tidb_profile_goroutines",
        23,
        r#"CREATE TABLE IF NOT EXISTS tidb_profile_goroutines (FUNCTION VARCHAR(512) NOT NULL,ID INT(8) NOT NULL,STATE VARCHAR(16) NOT NULL,LOCATION VARCHAR(512) NOT NULL);"#,
    ),
    (
        "tikv_profile_cpu",
        24,
        r#"CREATE TABLE IF NOT EXISTS tikv_profile_cpu (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_cpu",
        25,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_cpu (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_memory",
        26,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_memory (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_mutex",
        27,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_mutex (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_allocs",
        28,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_allocs (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_block",
        29,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_block (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,PERCENT_ABS VARCHAR(8) NOT NULL,PERCENT_REL VARCHAR(8) NOT NULL,ROOT_CHILD INT(8) NOT NULL,DEPTH INT(8) NOT NULL,FILE VARCHAR(512) NOT NULL);"#,
    ),
    (
        "pd_profile_goroutines",
        30,
        r#"CREATE TABLE IF NOT EXISTS pd_profile_goroutines (ADDRESS VARCHAR(64) NOT NULL,FUNCTION VARCHAR(512) NOT NULL,ID INT(8) NOT NULL,STATE VARCHAR(16) NOT NULL,LOCATION VARCHAR(512) NOT NULL);"#,
    ),
    (
        "status_by_connection",
        35,
        r#"CREATE TABLE IF NOT EXISTS status_by_connection (CONNECTION_ID bigint unsigned NOT NULL,VARIABLE_NAME varchar(64) NOT NULL,VARIABLE_VALUE varchar(1024) DEFAULT NULL,PRIMARY KEY (CONNECTION_ID,VARIABLE_NAME));"#,
    ),
];

/// Go `tableIDMap`: the id a `performance_schema` table reports.
#[must_use]
pub fn table_id(name: &str) -> Option<i64> {
    TABLES
        .iter()
        .find(|(table, _, _)| table.go_lower_eq(name))
        .map(|(_, offset, _)| PERFORMANCE_SCHEMA_DB_ID + offset)
}

/// Go `IsPredefinedTable`.
#[must_use]
pub fn is_predefined_table(name: &str) -> bool {
    table_id(name).is_some()
}

/// Go `perfschema.Init`: every [`TABLES`] entry built once per process
/// (`BuildTableInfoFromAST` under its Go id), as catalog entries keyed by
/// name.
pub fn tables() -> std::collections::HashMap<String, std::sync::Arc<tidb_infoschema::TableEntry>> {
    static TABLES_BUILT: std::sync::OnceLock<
        std::collections::HashMap<String, std::sync::Arc<tidb_infoschema::TableEntry>>,
    > = std::sync::OnceLock::new();
    TABLES_BUILT
        .get_or_init(|| {
            let mut scratch = SessionExtendedInfoSchema::memory_schema_scratch();
            for (_, offset, sql) in TABLES {
                run_create_system_table_in(
                    sql,
                    &mut scratch,
                    PERFORMANCE_SCHEMA,
                    PERFORMANCE_SCHEMA_DB_ID + offset,
                )
                .expect("Go's performance_schema DDL builds in this tier");
            }
            let tables = scratch
                .tables_of(PERFORMANCE_SCHEMA)
                .map(|(name, entry)| (name.to_owned(), std::sync::Arc::clone(entry)))
                .collect();
            SessionExtendedInfoSchema::register_virtual_schema(
                PERFORMANCE_SCHEMA_DB_ID,
                "PERFORMANCE_SCHEMA",
                &tables,
            );
            tables
        })
        .clone()
}

/// A memory schema's table built from its `CREATE TABLE` text, as Go's
/// `perfschema.Init` builds it: `BuildTableInfoFromAST` under
/// `metabuild.NewNonStrictContext()` (so `DEFAULT '0000-00-00 ...'` is
/// admitted), the reserved `table_id`, column ids numbered from 1, then
/// loaded like any table (`TableFromMeta`) and registered in `database`.
pub fn run_create_system_table_in(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    database: &str,
    table_id: i64,
) -> Result<(), tidb_driver_error::DriverError> {
    let stmt = tidb_parser::parse(sql).map_err(|e| {
        tidb_driver_error::DriverError::from(tidb_util::misc::syntax_error(format!("{e:?}")))
    })?;
    let tidb_ast::Stmt::Ddl(ddl) = &stmt else {
        return Err(tidb_driver_error::DriverError::unsupported(
            "only CREATE TABLE is supported here",
        ));
    };
    let tidb_ast::DdlStmt::CreateTable(create) = &**ddl else {
        return Err(tidb_driver_error::DriverError::unsupported(
            "only CREATE TABLE is supported here",
        ));
    };
    let mut info = tidb_ddl_build::table_info_build::build_table_info(
        create,
        tidb_mysql::charset::DefaultCharset,
        "",
    )
    .map_err(|error| tidb_driver_error::DriverError::Mysql(error.to_mysql_error()))?;
    info.id = table_id;
    for (offset, column) in info.columns.iter_deref().enumerate() {
        column.write().id = i64::try_from(offset).unwrap_or(0) + 1;
    }
    info.db_id = catalog.database_id(database).unwrap_or_default();
    info.state = tidb_model::SchemaState::PUBLIC;
    // Go `createPerfSchemaTable`: a virtual table holds no allocators, so
    // nothing can draw an id from it.
    let table = tidb_table::table_from_meta::cluster_table(
        &info,
        &tidb_table::table_from_meta::AutoIdSource::Unavailable,
    )
    .map_err(tidb_driver_error::DriverError::unsupported)?;
    let name = info.name.original().to_owned();
    catalog.register_kv_in(database, &name, table)
}

/// Go `perfschema`'s `init`: registers the `performance_schema` tables with
/// the infoschema, so every catalog built afterwards carries them.
pub fn register() {
    tidb_infoschema::register_performance_schema(tables);
}

/// A [`SessionExtendedInfoSchema::new`] with `performance_schema` registered first.
#[must_use]
pub fn catalog() -> SessionExtendedInfoSchema {
    register();
    SessionExtendedInfoSchema::new()
}

/// A [`SessionExtendedInfoSchema::mock`] with `performance_schema` registered first.
#[must_use]
pub fn mock_catalog() -> SessionExtendedInfoSchema {
    register();
    SessionExtendedInfoSchema::mock()
}
