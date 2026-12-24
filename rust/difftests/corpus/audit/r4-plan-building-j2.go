-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:
RS:1B;1a;2B;2a;3B;3a;<nil>;<nil>;<nil>
RS:1;2;3;<nil>;B;a
RS:1a;1b;1c;2a;2b;2c;3a;3b;3c
RS:1a|utf8mb4_bin|2;1b|utf8mb4_bin|2;1c|utf8mb4_bin|2;2a|utf8mb4_bin|2;2b|utf8mb4_bin|2;2c|utf8mb4_bin|2;3a|utf8mb4_bin|2;3b|utf8mb4_bin|2;3c|utf8mb4_bin|2
RS:2|4|5|3
ERR: 3593 You cannot use the window function 'first_value' in this context.'
RS:2
RS:4
ERR: 3593 You cannot use the window function 'first_value' in this context.'
RS:B;a
RS:
RS:<nil>;A;B;a;b;c
RS:<nil>;B;a;zz
RS:<nil>;B;a
OK
OK
RS:1|2;2|3;3|1;<nil>|0
RS:1|2;2|3;3|1;<nil>|0
ERR: 1054 Unknown column '?' in 'order clause'
RS:1|2;2|3;3|1;<nil>|0
RS:1|2;2|3;3|1;<nil>|0
ERR: 1054 Unknown column '?' in 'order clause'
OK
RS:3|3;4|1
RS:2|2;3|3
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.n.y' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 8111 Prepared statement not found
OK
RS:1|2;2|3;3|1;<nil>|0
OK
RS:<nil>|0
ERR: 1210 Incorrect arguments to LIMIT
ERR: 1210 Incorrect arguments to LIMIT
ERR: 1210 Incorrect arguments to LIMIT
OK
ERR: 1210 Incorrect arguments to LIMIT
OK
ERR: 1210 Incorrect arguments to LIMIT
RS:1|2;3|1
OK
RS:0;1;2;3;<nil>
ERR: 1054 Unknown column '?' in 'order clause'
OK
RS:1|2;2|5;3|6;<nil>|0
OK
RS:1,2,3
ERR: 1054 Unknown column '?' in 'order clause'
ERR: 1054 Unknown column '3' in 'order clause'
ERR: 1054 Unknown column '0' in 'order clause'
RS:1;2;3;<nil>
RS:1;2;3;<nil>
RS:1;2;3;<nil>
RS:1;2;3;<nil>
ERR: 1054 Unknown column '2' in 'order clause'
ERR: 1054 Unknown column '2' in 'order clause'
RS:23,12,31
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.n.y' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.n.x' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.n.x' which is not in SELECT list; this is incompatible with DISTINCT
RS:2;3;4;<nil>
RS:1|2;2|3;3|1;<nil>|0
ERR: 3066 Expression #1 of ORDER BY clause is not in SELECT list, contains aggregate function; this is incompatible with DISTINCT
RS:0;1
RS:1;2;3;<nil>
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
RS:0;1;2;3;<nil>
ERR: 1054 Unknown column 'n.x' in 'order clause'
RS:0;1;2;3;<nil>
ERR: 1052 Column 'y' in field list is ambiguous
RS:1|1;2|2;3|3;<nil>|<nil>
RS:1|2;2|3;3|1;<nil>|0
RS:0|<nil>;1|3;2|1;3|2
RS:1;2;3;<nil>
RS:2;3
RS:-1;-2;-3;<nil>
RS:-1;-2;-3;<nil>
RS:1;2;<nil>
RS:
RS:0
