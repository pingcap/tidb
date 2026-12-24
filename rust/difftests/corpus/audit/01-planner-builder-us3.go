-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:7|1;7|2
RS:<nil>;<nil>
RS:3;<nil>
RS:3;<nil>
RS:<nil>;<nil>
RS:2;3
RS:1|1;2|2;3|<nil>;<nil>|4
RS:d|d
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.c' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:d
RS:d|d|d|1
ERR: 1052 Column 'c' in group statement is ambiguous
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.c' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:2|1
RS:2|3
RS:2
RS:2,1
ERR: 1105 runtime error: index out of range [-1]
RS:1|1;2|1;none|2
RS:1;1;2;2;4;<nil>;<nil>;<nil>
RS:1|1;2|2;3|<nil>;<nil>|<nil>
RS:1;2;3;<nil>
RS:1;2
RS:1|1;2|2;3|<nil>;<nil>|<nil>
RS:1|1;2|2;4|4;<nil>|<nil>
RS:1|1|a|1|A|1|1|1;2|2|b|3|c|2|2|2
RS:1|1|a|1|A|1|1|1;2|2|b|3|c|<nil>|<nil>|<nil>
RS:1|1|1|1|1|a|1|A;2|2|2|2|2|b|3|c
RS:1|1|1|1|1|a|1|A;2|2|2|2|2|b|3|c;3|1|5|<nil>|<nil>|<nil>|<nil>|<nil>;4|3|3|<nil>|<nil>|<nil>|<nil>|<nil>
RS:1|1|A;2|3|c;<nil>|<nil>|<nil>;<nil>|<nil>|<nil>
ERR: 1052 Column 'a' in field list is ambiguous
RS:1
RS:1;2
RS:3
RS:2
OK
OK
RS:1|1;<nil>|<nil>
OK
RS:1|1;2|2
OK
RS:1|1|1;2|2|2;3|<nil>|3;<nil>|<nil>|<nil>
OK
RS:<nil>;<nil>;<nil>
ERR: 1105 'CREATE TABLE ... SELECT' is not implemented yet
ERR: 1146 Table 'test.ct' doesn't exist
ERR: 1146 Table 'test.ct' doesn't exist
ERR: 1146 Table 'test.ct' doesn't exist
