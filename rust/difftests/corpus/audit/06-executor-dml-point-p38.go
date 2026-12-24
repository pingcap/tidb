-- gorun 2d5f0e4a879e
OK
OK
RS:test|cl|1|5|5
RS:test|cl|1|5|5
OK
RS:test|g|0|12|12
OK
ERR: 8006 `admin checksum table` is unsupported on temporary tables.
ERR: 1146 Table 'test.nosuch' doesn't exist
OK
RS:test|sq|1|1|1
RS:INFORMATION_SCHEMA|TABLES|1|1|1
OK
RS:Warning|1105|compact skipped: no tiflash replica in the table
OK
RS:Warning|1105|compact skipped: no tiflash replica in the table
ERR: 1105 table:cl is not a partition table, but user specify partition name list:[p0]
OK
RS:Warning|1105|compact skipped: no tiflash replica in the table
ERR: 1735 Unknown partition 'px' in table 'g'
ERR: 1146 Table 'test.nosuch' doesn't exist
OK
RS:Warning|1105|compact skipped: no tiflash replica in the table
ERR: 1105 can't get any queries from statements_summary
RS:
ERR: 1105 empty SQLs
RS:max_index_columns|3|The maximum number of columns in an index.;max_num_index|5|The maximum number of indexes to recommend for a table.;max_num_query|1000|The maximum number of queries to recommend indexes.;timeout|30s|The timeout of index advisor.
OK
ERR: 1105 unknown option nosuch
OK
RS:;test|cl|idx_b|b|0|Column [b] appear in Equal or Range Predicate clause(s) in query: select `a` from `test` . `cl` where `b` = ?|[{"Query":"SELECT `a` FROM `test`.`cl` WHERE `b` = 1","Improvement":0.999037}]|CREATE INDEX idx_b ON cl(b)
RS:;test|cl|idx_b|b|0|Column [b] appear in Equal or Range Predicate clause(s) in query: select `a` from `test` . `cl` where `b` = ?|[{"Query":"SELECT `a` FROM `test`.`cl` WHERE `b` = 1","Improvement":0.999037}]|CREATE INDEX idx_b ON cl(b)
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
ERR: 1054 Unknown column 'nosuch' in 'field list'
ERR: 1105 unsupported action apply
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 22 near "status"
ERR: 1105 Load Stats: file path is empty
OK
ERR: 1105 plugin 'x' not found
ERR: 1105 plugin 'x' not found
RS:4|1
RS:12|1
ERR: 8212 Failed to split region ranges: the region size is too small, expected at least 1000, but got 250
ERR: 8212 Failed to split region ranges: the region size is too small, expected at least 1000, but got 250
ERR: 1105 Split table region lower value count should be 2
ERR: 8212 Failed to split region ranges: the region size is too small, expected at least 1000, but got 250
ERR: 1735 Unknown partition 'px' in table 'g'
RS:4|1
ERR: 1176 Key 'nosuch' doesn't exist in table 'cl'
ERR: 1136 Column count doesn't match value count at row 0
ERR: 1105 Split table region num exceeded the limit 1000
ERR: 8212 Failed to split region ranges: the region size is too small, expected at least 1000, but got 0
ERR: 8212 Failed to split region ranges: lower value 100 should less than the upper value 1
ERR: 1265 Incorrect value: 'x' for column 'c'
RS:3|1
