-- gorun 2d5f0e4a879e
RS:INFORMATION_SCHEMA|CLUSTER_SLOW_QUERY|Time|PRI;INFORMATION_SCHEMA|CLUSTER_TIDB_TRX|ID|PRI;INFORMATION_SCHEMA|SLOW_QUERY|Time|PRI;INFORMATION_SCHEMA|TIDB_TRX|ID|PRI;PERFORMANCE_SCHEMA|events_statements_summary_by_digest|SCHEMA_NAME|MUL;PERFORMANCE_SCHEMA|status_by_connection|CONNECTION_ID|PRI;PERFORMANCE_SCHEMA|status_by_connection|VARIABLE_NAME|PRI
RS:status_by_connection|0|PRIMARY|1|CONNECTION_ID|A|0|<nil>|<nil>||BTREE|||YES|<nil>|YES|NO;status_by_connection|0|PRIMARY|2|VARIABLE_NAME|A|0|<nil>|<nil>||BTREE|||YES|<nil>|YES|NO
RS:
RS:CLUSTER_SLOW_QUERY|PRIMARY|PRIMARY KEY;events_statements_summary_by_digest|SCHEMA_NAME|UNIQUE;status_by_connection|PRIMARY|PRIMARY KEY
RS:CLUSTER_SLOW_QUERY|PRIMARY|Time;events_statements_summary_by_digest|SCHEMA_NAME|DIGEST;events_statements_summary_by_digest|SCHEMA_NAME|SCHEMA_NAME;status_by_connection|PRIMARY|CONNECTION_ID;status_by_connection|PRIMARY|VARIABLE_NAME
RS:status_by_connection|CREATE TABLE `status_by_connection` (\n  `CONNECTION_ID` bigint unsigned NOT NULL,\n  `VARIABLE_NAME` varchar(64) NOT NULL,\n  `VARIABLE_VALUE` varchar(1024) DEFAULT NULL,\n  PRIMARY KEY (`CONNECTION_ID`,`VARIABLE_NAME`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:session_variables|CREATE TABLE `session_variables` (\n  `VARIABLE_NAME` varchar(64) NOT NULL,\n  `VARIABLE_VALUE` varchar(1024) NOT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
