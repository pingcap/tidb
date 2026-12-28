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

//! Go `pkg/sessionctx/vardef/sysvar.go`: MySQL-compatible system variable
//! names.

/// Go `MaskPwd` is the mask of password for LDAP variables.
pub const MASK_PWD: &str = "******";
/// Go `PessimisticTxnMode` is the name for `tidb_txn_mode` system variable.
pub const PESSIMISTIC_TXN_MODE: &str = "pessimistic";
/// Go `OptimisticTxnMode` is the name for `tidb_txn_mode` system variable.
pub const OPTIMISTIC_TXN_MODE: &str = "optimistic";
/// Go `CharacterSetConnection` is the name for `character_set_connection` system variable.
pub const CHARACTER_SET_CONNECTION: &str = "character_set_connection";
/// Go `CollationConnection` is the name for `collation_connection` system variable.
pub const COLLATION_CONNECTION: &str = "collation_connection";
/// Go `CharsetDatabase` is the name for `character_set_database` system variable.
pub const CHARSET_DATABASE: &str = "character_set_database";
/// Go `CollationDatabase` is the name for `collation_database` system variable.
pub const COLLATION_DATABASE: &str = "collation_database";
/// Go `CharacterSetFilesystem` is the name for `character_set_filesystem` system variable.
pub const CHARACTER_SET_FILESYSTEM: &str = "character_set_filesystem";
/// Go `CharacterSetClient` is the name for `character_set_client` system variable.
pub const CHARACTER_SET_CLIENT: &str = "character_set_client";
/// Go `CharacterSetSystem` is the name for `character_set_system` system variable.
pub const CHARACTER_SET_SYSTEM: &str = "character_set_system";
/// Go `GeneralLog` is the name for '`general_log`' system variable.
pub const GENERAL_LOG: &str = "general_log";
/// Go `AvoidTemporalUpgrade` is the name for '`avoid_temporal_upgrade`' system variable.
pub const AVOID_TEMPORAL_UPGRADE: &str = "avoid_temporal_upgrade";
/// Go `MaxPreparedStmtCount` is the name for '`max_prepared_stmt_count`' system variable.
pub const MAX_PREPARED_STMT_COUNT: &str = "max_prepared_stmt_count";
/// Go `BigTables` is the name for '`big_tables`' system variable.
pub const BIG_TABLES: &str = "big_tables";
/// Go `CheckProxyUsers` is the name for '`check_proxy_users`' system variable.
pub const CHECK_PROXY_USERS: &str = "check_proxy_users";
/// Go `CoreFile` is the name for '`core_file`' system variable.
pub const CORE_FILE: &str = "core_file";
/// Go `DefaultWeekFormat` is the name for '`default_week_format`' system variable.
pub const DEFAULT_WEEK_FORMAT: &str = "default_week_format";
/// Go `GroupConcatMaxLen` is the name for '`group_concat_max_len`' system variable.
pub const GROUP_CONCAT_MAX_LEN: &str = "group_concat_max_len";
/// Go `DelayKeyWrite` is the name for '`delay_key_write`' system variable.
pub const DELAY_KEY_WRITE: &str = "delay_key_write";
/// Go `EndMarkersInJSON` is the name for '`end_markers_in_json`' system variable.
pub const END_MARKERS_IN_JSON: &str = "end_markers_in_json";
/// Go `Hostname` is the name for 'hostname' system variable.
pub const HOSTNAME: &str = "hostname";
/// Go `InnodbCommitConcurrency` is the name for '`innodb_commit_concurrency`' system variable.
pub const INNODB_COMMIT_CONCURRENCY: &str = "innodb_commit_concurrency";
/// Go `InnodbFastShutdown` is the name for '`innodb_fast_shutdown`' system variable.
pub const INNODB_FAST_SHUTDOWN: &str = "innodb_fast_shutdown";
/// Go `InnodbLockWaitTimeout` is the name for '`innodb_lock_wait_timeout`' system variable.
pub const INNODB_LOCK_WAIT_TIMEOUT: &str = "innodb_lock_wait_timeout";
/// Go `MaxSortLength` is the name for '`max_sort_length`' system variable.
pub const MAX_SORT_LENGTH: &str = "max_sort_length";
/// Go `MaxSpRecursionDepth` is the name for '`max_sp_recursion_depth`' system variable.
pub const MAX_SP_RECURSION_DEPTH: &str = "max_sp_recursion_depth";
/// Go `MaxUserConnections` is the name for '`max_user_connections`' system variable.
pub const MAX_USER_CONNECTIONS: &str = "max_user_connections";
/// Go `OfflineMode` is the name for '`offline_mode`' system variable.
pub const OFFLINE_MODE: &str = "offline_mode";
/// Go `InteractiveTimeout` is the name for '`interactive_timeout`' system variable.
pub const INTERACTIVE_TIMEOUT: &str = "interactive_timeout";
/// Go `FlushTime` is the name for '`flush_time`' system variable.
pub const FLUSH_TIME: &str = "flush_time";
/// Go `PseudoSlaveMode` is the name for '`pseudo_slave_mode`' system variable.
pub const PSEUDO_SLAVE_MODE: &str = "pseudo_slave_mode";
/// Go `LowPriorityUpdates` is the name for '`low_priority_updates`' system variable.
pub const LOW_PRIORITY_UPDATES: &str = "low_priority_updates";
/// Go `LowerCaseTableNames` is the name for '`lower_case_table_names`' system variable.
pub const LOWER_CASE_TABLE_NAMES: &str = "lower_case_table_names";
/// Go `SessionTrackGtids` is the name for '`session_track_gtids`' system variable.
pub const SESSION_TRACK_GTIDS: &str = "session_track_gtids";
/// Go `OldPasswords` is the name for '`old_passwords`' system variable.
pub const OLD_PASSWORDS: &str = "old_passwords";
/// Go `MaxConnections` is the name for '`max_connections`' system variable.
pub const MAX_CONNECTIONS: &str = "max_connections";
/// Go `SkipNameResolve` is the name for '`skip_name_resolve`' system variable.
pub const SKIP_NAME_RESOLVE: &str = "skip_name_resolve";
/// Go `ForeignKeyChecks` is the name for '`foreign_key_checks`' system variable.
pub const FOREIGN_KEY_CHECKS: &str = "foreign_key_checks";
/// Go `SQLSafeUpdates` is the name for '`sql_safe_updates`' system variable.
pub const SQL_SAFE_UPDATES: &str = "sql_safe_updates";
/// Go `WarningCount` is the name for '`warning_count`' system variable.
pub const WARNING_COUNT: &str = "warning_count";
/// Go `ErrorCount` is the name for '`error_count`' system variable.
pub const ERROR_COUNT: &str = "error_count";
/// Go `DefaultPasswordLifetime` is the name for '`default_password_lifetime`' system variable.
pub const DEFAULT_PASSWORD_LIFETIME: &str = "default_password_lifetime";
/// Go `DisconnectOnExpiredPassword` is the name for '`disconnect_on_expired_password`' system
/// variable.
pub const DISCONNECT_ON_EXPIRED_PASSWORD: &str = "disconnect_on_expired_password";
/// Go `SQLSelectLimit` is the name for '`sql_select_limit`' system variable.
pub const SQL_SELECT_LIMIT: &str = "sql_select_limit";
/// Go `MaxConnectErrors` is the name for '`max_connect_errors`' system variable.
pub const MAX_CONNECT_ERRORS: &str = "max_connect_errors";
/// Go `TableDefinitionCache` is the name for '`table_definition_cache`' system variable.
pub const TABLE_DEFINITION_CACHE: &str = "table_definition_cache";
/// Go `Timestamp` is the name for 'timestamp' system variable.
pub const TIMESTAMP: &str = "timestamp";
/// Go `ConnectTimeout` is the name for '`connect_timeout`' system variable.
pub const CONNECT_TIMEOUT: &str = "connect_timeout";
/// Go `SyncBinlog` is the name for '`sync_binlog`' system variable.
pub const SYNC_BINLOG: &str = "sync_binlog";
/// Go `BlockEncryptionMode` is the name for '`block_encryption_mode`' system variable.
pub const BLOCK_ENCRYPTION_MODE: &str = "block_encryption_mode";
/// Go `WaitTimeout` is the name for '`wait_timeout`' system variable.
pub const WAIT_TIMEOUT: &str = "wait_timeout";
/// Go `Version` is the name of 'version' system variable.
pub const VERSION: &str = "version";
/// Go `VersionComment` is the name of '`version_comment`' system variable.
pub const VERSION_COMMENT: &str = "version_comment";
/// Go `PluginDir` is the name of '`plugin_dir`' system variable.
pub const PLUGIN_DIR: &str = "plugin_dir";
/// Go `PluginLoad` is the name of '`plugin_load`' system variable.
pub const PLUGIN_LOAD: &str = "plugin_load";
/// Go `PluginAuditLogBufferSize` is the name of '`plugin_audit_log_buffer_size`' system variable.
pub const PLUGIN_AUDIT_LOG_BUFFER_SIZE: &str = "plugin_audit_log_buffer_size";
/// Go `PluginAuditLogFlushInterval` is the name of '`plugin_audit_log_flush_interval`' system
/// variable.
pub const PLUGIN_AUDIT_LOG_FLUSH_INTERVAL: &str = "plugin_audit_log_flush_interval";
/// Go `TiDBEnableDDL` indicates whether the tidb-server campaigns the DDL owner,.
pub const TIDB_ENABLE_DDL: &str = "tidb_enable_ddl";
/// Go `TiDBEnableStatsOwner` indicates whether the tidb-server campaigns the Stats owner,.
pub const TIDB_ENABLE_STATS_OWNER: &str = "tidb_enable_stats_owner";
/// Go `Port` is the name for 'port' system variable.
pub const PORT: &str = "port";
/// Go `DataDir` is the name for 'datadir' system variable.
pub const DATA_DIR: &str = "datadir";
/// Go `Profiling` is the name for 'Profiling' system variable.
pub const PROFILING: &str = "profiling";
/// Go `Socket` is the name for 'socket' system variable.
pub const SOCKET: &str = "socket";
/// Go `BinlogOrderCommits` is the name for '`binlog_order_commits`' system variable.
pub const BINLOG_ORDER_COMMITS: &str = "binlog_order_commits";
/// Go `MasterVerifyChecksum` is the name for '`master_verify_checksum`' system variable.
pub const MASTER_VERIFY_CHECKSUM: &str = "master_verify_checksum";
/// Go `SuperReadOnly` is the name for '`super_read_only`' system variable.
pub const SUPER_READ_ONLY: &str = "super_read_only";
/// Go `SQLNotes` is the name for '`sql_notes`' system variable.
pub const SQL_NOTES: &str = "sql_notes";
/// Go `SlaveCompressedProtocol` is the name for '`slave_compressed_protocol`' system variable.
pub const SLAVE_COMPRESSED_PROTOCOL: &str = "slave_compressed_protocol";
/// Go `BinlogRowQueryLogEvents` is the name for '`binlog_rows_query_log_events`' system variable.
pub const BINLOG_ROW_QUERY_LOG_EVENTS: &str = "binlog_rows_query_log_events";
/// Go `LogSlowSlaveStatements` is the name for '`log_slow_slave_statements`' system variable.
pub const LOG_SLOW_SLAVE_STATEMENTS: &str = "log_slow_slave_statements";
/// Go `LogSlowAdminStatements` is the name for '`log_slow_admin_statements`' system variable.
pub const LOG_SLOW_ADMIN_STATEMENTS: &str = "log_slow_admin_statements";
/// Go `LogQueriesNotUsingIndexes` is the name for '`log_queries_not_using_indexes`' system
/// variable.
pub const LOG_QUERIES_NOT_USING_INDEXES: &str = "log_queries_not_using_indexes";
/// Go `SQLAutoIsNull` is the name for '`sql_auto_is_null`' system variable.
pub const SQL_AUTO_IS_NULL: &str = "sql_auto_is_null";
/// Go `RelayLogPurge` is the name for '`relay_log_purge`' system variable.
pub const RELAY_LOG_PURGE: &str = "relay_log_purge";
/// Go `AutomaticSpPrivileges` is the name for '`automatic_sp_privileges`' system variable.
pub const AUTOMATIC_SP_PRIVILEGES: &str = "automatic_sp_privileges";
/// Go `SQLQuoteShowCreate` is the name for '`sql_quote_show_create`' system variable.
pub const SQL_QUOTE_SHOW_CREATE: &str = "sql_quote_show_create";
/// Go `SlowQueryLog` is the name for '`slow_query_log`' system variable.
pub const SLOW_QUERY_LOG: &str = "slow_query_log";
/// Go `BinlogDirectNonTransactionalUpdates` is the name for
/// '`binlog_direct_non_transactional_updates`' system variable.
pub const BINLOG_DIRECT_NON_TRANSACTIONAL_UPDATES: &str = "binlog_direct_non_transactional_updates";
/// Go `SQLBigSelects` is the name for '`sql_big_selects`' system variable.
pub const SQL_BIG_SELECTS: &str = "sql_big_selects";
/// Go `LogBinTrustFunctionCreators` is the name for '`log_bin_trust_function_creators`' system
/// variable.
pub const LOG_BIN_TRUST_FUNCTION_CREATORS: &str = "log_bin_trust_function_creators";
/// Go `OldAlterTable` is the name for '`old_alter_table`' system variable.
pub const OLD_ALTER_TABLE: &str = "old_alter_table";
/// Go `EnforceGtidConsistency` is the name for '`enforce_gtid_consistency`' system variable.
pub const ENFORCE_GTID_CONSISTENCY: &str = "enforce_gtid_consistency";
/// Go `SecureAuth` is the name for '`secure_auth`' system variable.
pub const SECURE_AUTH: &str = "secure_auth";
/// Go `UniqueChecks` is the name for '`unique_checks`' system variable.
pub const UNIQUE_CHECKS: &str = "unique_checks";
/// Go `SQLWarnings` is the name for '`sql_warnings`' system variable.
pub const SQL_WARNINGS: &str = "sql_warnings";
/// Go `AutoCommit` is the name for 'autocommit' system variable.
pub const AUTO_COMMIT: &str = "autocommit";
/// Go `KeepFilesOnCreate` is the name for '`keep_files_on_create`' system variable.
pub const KEEP_FILES_ON_CREATE: &str = "keep_files_on_create";
/// Go `ShowOldTemporals` is the name for '`show_old_temporals`' system variable.
pub const SHOW_OLD_TEMPORALS: &str = "show_old_temporals";
/// Go `LocalInFile` is the name for '`local_infile`' system variable.
pub const LOCAL_IN_FILE: &str = "local_infile";
/// Go `PerformanceSchema` is the name for '`performance_schema`' system variable.
pub const PERFORMANCE_SCHEMA: &str = "performance_schema";
/// Go `PerformanceSchemaSessionConnectAttrsSize` is the name for
/// '`performance_schema_session_connect_attrs_size`' system variable.
pub const PERFORMANCE_SCHEMA_SESSION_CONNECT_ATTRS_SIZE: &str = "performance_schema_session_connect_attrs_size";
/// Go `Flush` is the name for 'flush' system variable.
pub const FLUSH: &str = "flush";
/// Go `SlaveAllowBatching` is the name for '`slave_allow_batching`' system variable.
pub const SLAVE_ALLOW_BATCHING: &str = "slave_allow_batching";
/// Go `MyISAMUseMmap` is the name for '`myisam_use_mmap`' system variable.
pub const MY_ISAM_USE_MMAP: &str = "myisam_use_mmap";
/// Go `InnodbFilePerTable` is the name for '`innodb_file_per_table`' system variable.
pub const INNODB_FILE_PER_TABLE: &str = "innodb_file_per_table";
/// Go `InnodbLogCompressedPages` is the name for '`innodb_log_compressed_pages`' system variable.
pub const INNODB_LOG_COMPRESSED_PAGES: &str = "innodb_log_compressed_pages";
/// Go `InnodbPrintAllDeadlocks` is the name for '`innodb_print_all_deadlocks`' system variable.
pub const INNODB_PRINT_ALL_DEADLOCKS: &str = "innodb_print_all_deadlocks";
/// Go `InnodbStrictMode` is the name for '`innodb_strict_mode`' system variable.
pub const INNODB_STRICT_MODE: &str = "innodb_strict_mode";
/// Go `InnodbCmpPerIndexEnabled` is the name for '`innodb_cmp_per_index_enabled`' system variable.
pub const INNODB_CMP_PER_INDEX_ENABLED: &str = "innodb_cmp_per_index_enabled";
/// Go `InnodbBufferPoolDumpAtShutdown` is the name for '`innodb_buffer_pool_dump_at_shutdown`'
/// system variable.
pub const INNODB_BUFFER_POOL_DUMP_AT_SHUTDOWN: &str = "innodb_buffer_pool_dump_at_shutdown";
/// Go `InnodbAdaptiveHashIndex` is the name for '`innodb_adaptive_hash_index`' system variable.
pub const INNODB_ADAPTIVE_HASH_INDEX: &str = "innodb_adaptive_hash_index";
/// Go `InnodbFtEnableStopword` is the name for '`innodb_ft_enable_stopword`' system variable.
pub const INNODB_FT_ENABLE_STOPWORD: &str = "innodb_ft_enable_stopword";
/// Go `InnodbOptimizeFullTextOnly` is the name for '`innodb_optimize_fulltext_only`' system
/// variable.
pub const INNODB_OPTIMIZE_FULL_TEXT_ONLY: &str = "innodb_optimize_fulltext_only";
/// Go `InnodbStatusOutputLocks` is the name for '`innodb_status_output_locks`' system variable.
pub const INNODB_STATUS_OUTPUT_LOCKS: &str = "innodb_status_output_locks";
/// Go `InnodbBufferPoolDumpNow` is the name for '`innodb_buffer_pool_dump_now`' system variable.
pub const INNODB_BUFFER_POOL_DUMP_NOW: &str = "innodb_buffer_pool_dump_now";
/// Go `InnodbBufferPoolLoadNow` is the name for '`innodb_buffer_pool_load_now`' system variable.
pub const INNODB_BUFFER_POOL_LOAD_NOW: &str = "innodb_buffer_pool_load_now";
/// Go `InnodbStatsOnMetadata` is the name for '`innodb_stats_on_metadata`' system variable.
pub const INNODB_STATS_ON_METADATA: &str = "innodb_stats_on_metadata";
/// Go `InnodbDisableSortFileCache` is the name for '`innodb_disable_sort_file_cache`' system
/// variable.
pub const INNODB_DISABLE_SORT_FILE_CACHE: &str = "innodb_disable_sort_file_cache";
/// Go `InnodbStatsAutoRecalc` is the name for '`innodb_stats_auto_recalc`' system variable.
pub const INNODB_STATS_AUTO_RECALC: &str = "innodb_stats_auto_recalc";
/// Go `InnodbBufferPoolLoadAbort` is the name for '`innodb_buffer_pool_load_abort`' system
/// variable.
pub const INNODB_BUFFER_POOL_LOAD_ABORT: &str = "innodb_buffer_pool_load_abort";
/// Go `InnodbStatsPersistent` is the name for '`innodb_stats_persistent`' system variable.
pub const INNODB_STATS_PERSISTENT: &str = "innodb_stats_persistent";
/// Go `InnodbRandomReadAhead` is the name for '`innodb_random_read_ahead`' system variable.
pub const INNODB_RANDOM_READ_AHEAD: &str = "innodb_random_read_ahead";
/// Go `InnodbAdaptiveFlushing` is the name for '`innodb_adaptive_flushing`' system variable.
pub const INNODB_ADAPTIVE_FLUSHING: &str = "innodb_adaptive_flushing";
/// Go `InnodbTableLocks` is the name for '`innodb_table_locks`' system variable.
pub const INNODB_TABLE_LOCKS: &str = "innodb_table_locks";
/// Go `InnodbStatusOutput` is the name for '`innodb_status_output`' system variable.
pub const INNODB_STATUS_OUTPUT: &str = "innodb_status_output";
/// Go `NetBufferLength` is the name for '`net_buffer_length`' system variable.
pub const NET_BUFFER_LENGTH: &str = "net_buffer_length";
/// Go `TxReadOnly` is the name of '`tx_read_only`' system variable.
pub const TX_READ_ONLY: &str = "tx_read_only";
/// Go `TransactionReadOnly` is the name of '`transaction_read_only`' system variable.
pub const TRANSACTION_READ_ONLY: &str = "transaction_read_only";
/// Go `CharacterSetServer` is the name of '`character_set_server`' system variable.
pub const CHARACTER_SET_SERVER: &str = "character_set_server";
/// Go `AutoIncrementIncrement` is the name of '`auto_increment_increment`' system variable.
pub const AUTO_INCREMENT_INCREMENT: &str = "auto_increment_increment";
/// Go `AutoIncrementOffset` is the name of '`auto_increment_offset`' system variable.
pub const AUTO_INCREMENT_OFFSET: &str = "auto_increment_offset";
/// Go `InitConnect` is the name of '`init_connect`' system variable.
pub const INIT_CONNECT: &str = "init_connect";
/// Go `CollationServer` is the name of '`collation_server`' variable.
pub const COLLATION_SERVER: &str = "collation_server";
/// Go `DefaultCollationForUTF8MB4` is the name of '`default_collation_for_utf8mb4`' variable.
pub const DEFAULT_COLLATION_FOR_UTF8MB4: &str = "default_collation_for_utf8mb4";
/// Go `NetWriteTimeout` is the name of '`net_write_timeout`' variable.
pub const NET_WRITE_TIMEOUT: &str = "net_write_timeout";
/// Go `ThreadPoolSize` is the name of '`thread_pool_size`' variable.
pub const THREAD_POOL_SIZE: &str = "thread_pool_size";
/// Go `WindowingUseHighPrecision` is the name of '`windowing_use_high_precision`' system variable.
pub const WINDOWING_USE_HIGH_PRECISION: &str = "windowing_use_high_precision";
/// Go `OptimizerSwitch` is the name of '`optimizer_switch`' system variable.
pub const OPTIMIZER_SWITCH: &str = "optimizer_switch";
/// Go `SystemTimeZone` is the name of '`system_time_zone`' system variable.
pub const SYSTEM_TIME_ZONE: &str = "system_time_zone";
/// Go `CTEMaxRecursionDepth` is the name of '`cte_max_recursion_depth`' system variable.
pub const CTE_MAX_RECURSION_DEPTH: &str = "cte_max_recursion_depth";
/// Go `SQLModeVar` is the name of the '`sql_mode`' system variable.
pub const SQL_MODE_VAR: &str = "sql_mode";
/// Go `CharacterSetResults` is the name of the '`character_set_results`' system variable.
pub const CHARACTER_SET_RESULTS: &str = "character_set_results";
/// Go `MaxAllowedPacket` is the name of the '`max_allowed_packet`' system variable.
pub const MAX_ALLOWED_PACKET: &str = "max_allowed_packet";
/// Go `TimeZone` is the name of the '`time_zone`' system variable.
pub const TIME_ZONE: &str = "time_zone";
/// Go `TxnIsolation` is the name of the '`tx_isolation`' system variable.
pub const TXN_ISOLATION: &str = "tx_isolation";
/// Go `TransactionIsolation` is the name of the '`transaction_isolation`' system variable.
pub const TRANSACTION_ISOLATION: &str = "transaction_isolation";
/// Go `TxnIsolationOneShot` is the name of the '`tx_isolation_one_shot`' system variable.
pub const TXN_ISOLATION_ONE_SHOT: &str = "tx_isolation_one_shot";
/// Go `MaxExecutionTime` is the name of the '`max_execution_time`' system variable.
pub const MAX_EXECUTION_TIME: &str = "max_execution_time";
/// Go `TiDBMaxKeysRead` is the name of the '`tidb_max_keys_read`' system variable.
pub const TIDB_MAX_KEYS_READ: &str = "tidb_max_keys_read";
/// Go `TiKVClientReadTimeout` is the name of the '`tikv_client_read_timeout`' system variable.
pub const TI_KV_CLIENT_READ_TIMEOUT: &str = "tikv_client_read_timeout";
/// Go `TiDBLoadBindingTimeout` is the name of the '`tidb_load_binding_timeout`' system variable.
pub const TIDB_LOAD_BINDING_TIMEOUT: &str = "tidb_load_binding_timeout";
/// Go `TiDBEnableBindingUsage` is the name of the '`tidb_enable_binding_usage`' system variable.
pub const TIDB_ENABLE_BINDING_USAGE: &str = "tidb_enable_binding_usage";
/// Go `ReadOnly` is the name of the '`read_only`' system variable.
pub const READ_ONLY: &str = "read_only";
/// Go `DefaultAuthPlugin` is the name of '`default_authentication_plugin`' system variable.
pub const DEFAULT_AUTH_PLUGIN: &str = "default_authentication_plugin";
/// Go `LastInsertID` is the name of '`last_insert_id`' system variable.
pub const LAST_INSERT_ID: &str = "last_insert_id";
/// Go `Identity` is the name of 'identity' system variable.
pub const IDENTITY: &str = "identity";
/// Go `TiDBAllowFunctionForExpressionIndex` is the name of `TiDBAllowFunctionForExpressionIndex`
/// system variable.
pub const TIDB_ALLOW_FUNCTION_FOR_EXPRESSION_INDEX: &str = "tidb_allow_function_for_expression_index";
/// Go `RandSeed1` is the name of '`rand_seed1`' system variable.
pub const RAND_SEED1: &str = "rand_seed1";
/// Go `RandSeed2` is the name of '`rand_seed2`' system variable.
pub const RAND_SEED2: &str = "rand_seed2";
/// Go `SQLRequirePrimaryKey` is the name of `sql_require_primary_key` system variable.
pub const SQL_REQUIRE_PRIMARY_KEY: &str = "sql_require_primary_key";
/// Go `ValidatePasswordEnable` turns on/off the validation of password.
pub const VALIDATE_PASSWORD_ENABLE: &str = "validate_password.enable";
/// Go `ValidatePasswordPolicy` specifies the password policy enforced by `validate_password`.
pub const VALIDATE_PASSWORD_POLICY: &str = "validate_password.policy";
/// Go `ValidatePasswordCheckUserName` controls whether `validate_password` compares passwords to
/// the user name part of the effective user account for the current session.
pub const VALIDATE_PASSWORD_CHECK_USER_NAME: &str = "validate_password.check_user_name";
/// Go `ValidatePasswordLength` specified the minimum number of characters that `validate_password`
/// requires passwords to have.
pub const VALIDATE_PASSWORD_LENGTH: &str = "validate_password.length";
/// Go `ValidatePasswordMixedCaseCount` specified the minimum number of lowercase and uppercase
/// characters that `validate_password` requires.
pub const VALIDATE_PASSWORD_MIXED_CASE_COUNT: &str = "validate_password.mixed_case_count";
/// Go `ValidatePasswordNumberCount` specified the minimum number of numeric (digit) characters that
/// `validate_password` requires.
pub const VALIDATE_PASSWORD_NUMBER_COUNT: &str = "validate_password.number_count";
/// Go `ValidatePasswordSpecialCharCount` specified the minimum number of nonalphanumeric characters
/// that `validate_password` requires.
pub const VALIDATE_PASSWORD_SPECIAL_CHAR_COUNT: &str = "validate_password.special_char_count";
/// Go `ValidatePasswordDictionary` specified the dictionary that `validate_password` uses for
/// checking passwords. Each word is separated by semicolon (;).
pub const VALIDATE_PASSWORD_DICTIONARY: &str = "validate_password.dictionary";
