-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:t1
RS:t3
ERR: 1054 Unknown column 'tables_in_x' in 'where clause'
RS:a|int|NO|PRI|<nil>|
RS:c|int|YES||<nil>|
RS:a|int|<nil>|NO|PRI|<nil>||select,insert,update,references|
RS:a|int|NO|PRI|<nil>|
RS:c|int|YES||<nil>|
RS:a|int|NO|PRI|<nil>|
RS:a|int|NO|PRI|<nil>|
RS:t1|0|PRIMARY|1|a|A|0|<nil>|<nil>||BTREE|||YES|<nil>|YES|NO
RS:
RS:utf8mb4_bin|utf8mb4|46|Yes|Yes|1|PAD SPACE
RS:t3|BASE TABLE
RS:t1|CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
RS:
RS:
RS:ALTER MASKING POLICY|Server Admin|;APPLICATION_PASSWORD_ADMIN|Server Admin|;Alter routine|Functions,Procedures|To alter or drop stored functions/procedures;Alter|Tables|To alter the table;BACKUP_ADMIN|Server Admin|;CONNECTION_ADMIN|Server Admin|;CREATE MASKING POLICY|Server Admin|;Config|Server Admin|To use SHOW CONFIG and SET CONFIG statements;Create role|Server Admin|To create new roles;Create routine|Databases|To use CREATE FUNCTION/PROCEDURE;Create tablespace|Server Admin|To create/alter/drop tablespaces;Create temporary tables|Databases|To use CREATE TEMPORARY TABLE;Create user|Server Admin|To create new users;Create view|Tables|To create new views;Create|Databases,Tables,Indexes|To create new databases and tables;DASHBOARD_CLIENT|Server Admin|;DROP MASKING POLICY|Server Admin|;Delete|Tables|To delete existing rows;Drop role|Server Admin|To drop roles;Drop|Databases,Tables|To drop databases, tables, and views;Event|Server Admin|To create, alter, drop and execute events;Execute|Functions,Procedures|To execute stored routines;File|File access on server|To read and write files on the server;Grant option|Databases,Tables,Functions,Procedures|To give to other users those privileges you possess;Index|Tables|To create or drop indexes;Insert|Tables|To insert data into tables;Lock tables|Databases|To use LOCK TABLES (together with SELECT privilege);Operate view|Tables|To execute materialized view and materialized view log maintenance operations;PLACEMENT_ADMIN|Server Admin|;Process|Server Admin|To view the plain text of currently executing queries;Proxy|Server Admin|To make proxy user possible;RESOURCE_GROUP_ADMIN|Server Admin|;RESOURCE_GROUP_USER|Server Admin|;RESTORE_ADMIN|Server Admin|;RESTRICTED_CONNECTION_ADMIN|Server Admin|;RESTRICTED_PRIV_ADMIN|Server Admin|;RESTRICTED_REPLICA_WRITER_ADMIN|Server Admin|;RESTRICTED_SQL_ADMIN|Server Admin|;RESTRICTED_STATUS_ADMIN|Server Admin|;RESTRICTED_TABLES_ADMIN|Server Admin|;RESTRICTED_USER_ADMIN|Server Admin|;RESTRICTED_VARIABLES_ADMIN|Server Admin|;ROLE_ADMIN|Server Admin|;References|Databases,Tables|To have references on tables;Reload|Server Admin|To reload or refresh tables, logs and privileges;Replication client|Server Admin|To ask where the slave or master servers are;Replication slave|Server Admin|To read binary log events from the master;SYSTEM_USER|Server Admin|;SYSTEM_VARIABLES_ADMIN|Server Admin|;Select|Tables|To retrieve rows from table;Show databases|Server Admin|To see all databases with SHOW DATABASES;Show view|Tables|To see views with SHOW CREATE VIEW;Shutdown|Server Admin|To shut down the server;Super|Server Admin|To use KILL thread, SET GLOBAL, CHANGE MASTER, etc.;TRAFFIC_CAPTURE_ADMIN|Server Admin|;TRAFFIC_REPLAY_ADMIN|Server Admin|;Trigger|Tables|To use triggers;Update|Tables|To update existing rows;Usage|Server Admin|No privileges - allow connect only
OK
RS:
RS:
RS:t1|CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:
RS:
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
RS:
RS:
