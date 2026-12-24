-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1|2|3|2020-01-01| x |[1]|1|10;4|5|6|2021-01-01|y|{}|<nil>|<nil>
RS:1;1;4;4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near "dual"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 26 near ", t"
RS:
RS:1|10;7|70
ERR: 1248 Every derived table must have its own alias
RS:1|10;7|70
ERR: 1051 Unknown table ''
ERR: 1051 Unknown table ''
ERR: 1235 This version of TiDB doesn't yet support 'FULL OUTER JOIN'
ERR: 1054 Unknown column 't1.a' in 'on clause'
RS:1|10|1|100;1|10|8|80;7|70|1|100;7|70|8|80
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 22 near "order by 1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near "limit 1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near "order by a"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "limit 2"
RS:4
RS:4
RS:1
RS:1;4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 50 near "with ties"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 24 near "1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 24 near "1 rows fetch next 1 row only"
RS:1;4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 42 near "18446744073709551616"
RS:4
RS:1;7
RS:1;7
ERR: 1105 Can't find column test.t1._tidb_rowid in schema Column: [test.t1.a] PKOrUK: [] NullableUK: []
RS:1;7
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 36 near "1.5"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 31 near "wait 1"
ERR: 1105 Can't find column test.t1._tidb_rowid in schema Column: [test.t1.a] PKOrUK: [] NullableUK: []
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 30 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 31 near "for update"
RS:1;4;<nil>
RS:1|2|3;1|<nil>|3;4|5|6;4|<nil>|6;<nil>|<nil>|9
ERR: 1235 function GROUP BY expr ASC|DESC has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
RS:4
RS:4
RS:1;4
RS:1;5
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near "window w as ()"
ERR: 1221 Incorrect usage of ALL and DISTINCT
ERR: 1221 Incorrect usage of ALL and DISTINCT
RS:1;4
RS:1;4
RS:1;4
RS:1;4
RS:1
RS:1;4
RS:1
RS:1|2
RS:1;2;3;4;5
RS:1;2;3
RS:1
RS:1;2
RS:1
RS:1;5
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 25 near "with y as (select 2) select * from x"
RS:2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near "select as (select 1) select 1"
RS:1
RS:1;2
RS:1
RS:1|10;7|70
ERR: 1051 Unknown table ''
RS:1
ERR: 1051 Unknown table ''
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 27 near "insert into t1 select 1,1"
OK
RS:1;2;2
RS:1
RS:1
RS:3
ERR: 1105 TiDB do not support except all
ERR: 1105 TiDB do not support intersect all
RS:1
RS:4;7
RS:1
RS:4
RS:1
RS:1
RS:1;2;3
RS:1;2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 14 near "for update"
RS:1|2|3|2020-01-01| x |[1]|1|2|3|2020-01-01| x |[1]|1|10
RS:1|2|3|2020-01-01| x |[1]|1|10|1|100;4|5|6|2021-01-01|y|{}|1|10|1|100
RS:1|2|3|2020-01-01| x |[1]|1|10|1|100
RS:4
RS:6
ERR: 1054 Unknown column 't.a' in 'on clause'
RS:6
RS:12
RS:1
RS:3
RS:1
RS:1|2|3|2020-01-01| x |[1]|10
RS:1|2|3|2020-01-01| x |[1]|10;4|5|6|2021-01-01|y|{}|<nil>
RS:1|10|2|3|2020-01-01| x |[1];5|6|<nil>|<nil>|<nil>|<nil>|<nil>;7|70|<nil>|<nil>|<nil>|<nil>|<nil>
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "inner join t1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 31 near "natural join t1"
RS:1|2|3|2020-01-01| x |[1]|10
RS:1|2|3|2020-01-01| x |[1]|10
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near ")"
RS:6
RS:1
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 35 near ""
RS:2
RS:2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 44 near ""
RS:2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 26 near "x"
RS:1
RS:2
RS:4
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 35 near "'x'"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 38 near "'x'"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 26 near "'x'"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "'x'"
RS:1|2|3|4
RS:1
RS:1;4
RS:1;4
ERR: 1176 Key 'primary' doesn't exist in table 't'
ERR: 1052 Column 'a' in field list is ambiguous
RS:1;4
RS:1;4
RS:1;4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 31 near "'ia')"
ERR: 1176 Key 'nosuch' doesn't exist in table 't'
RS:1;4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near "x"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 35 near "use index (ib)"
ERR: 1747 PARTITION () clause on non partitioned table
ERR: 8128 Invalid TABLESAMPLE: Only supports REGIONS sampling method
ERR: 8128 Invalid TABLESAMPLE: Only supports REGIONS sampling method
ERR: 8128 Invalid TABLESAMPLE: Only supports REGIONS sampling method
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 47 near "as x"
ERR: 1102 Incorrect database name ' '
ERR: 1146 Table 'test.t ' doesn't exist
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near ".t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 21 near ".a"
RS:1|2|3|2020-01-01| x |[1]|1|1|1|2|3|2020-01-01| x |[1];4|5|6|2021-01-01|y|{}|4|4|4|5|6|2021-01-01|y|{}
RS:1|2|3|2020-01-01| x |[1]|1;4|5|6|2021-01-01|y|{}|4
ERR: 8122 Wildcard fields without any table name appears in wrong place
ERR: 8122 Wildcard fields without any table name appears in wrong place
RS:1;4
RS:1;4
RS:1|2;4|5
ERR: 1054 Unknown column '0' in 'order clause'
ERR: 1054 Unknown column '3' in 'order clause'
RS:1;4
RS:1;4
RS:1;4
RS:1;4
RS:1;4
RS:1;4
ERR: 1105 Unknown column '2' in 'group statement'
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1056 Can't group on 'count(*)'
RS:1|10;5|6;7|70
RS:7|70
RS:1|10;1|100;5|6;7|70;8|80
ERR: 1051 Unknown table ''
ERR: 1051 Unknown table ''
ERR: 1051 Unknown table ''
ERR: 1051 Unknown table ''
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 8 near "(1)"
ERR: 1051 Unknown table ''
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 2 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 6 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 9 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 11 near "from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 21 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 16 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 13 near ""
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 12 near "b"
RS:1|1
RS:2
RS:2
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near ", 1"
RS:1
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near "1,2)"
