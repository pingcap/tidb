select column_name,column_type from information_schema.columns where table_name='TIDB_STATEMENTS_STATS' order by ordinal_position
