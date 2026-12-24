-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1|1|1;2|2|2
RS:1|1|1;2|2|2
RS:1|1|1;2|2|2
RS:1|1|1;2|2|2;<nil>|4|<nil>;<nil>|<nil>|<nil>
RS:1|1|1;2|2|2;3|<nil>|2;<nil>|<nil>|<nil>
RS:1|1|1|1;2|2|2|2
RS:1|1|2|1;2|2|3|2
RS:1|1|2|1;2|2|3|2;<nil>|4|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>
RS:3;<nil>
RS:4;<nil>
RS:1|1|1;2|2|2
RS:1|1|1;2|2|2
RS:1|1|1;2|2|2;<nil>|<nil>|<nil>
RS:1|1;2|2;3|<nil>;<nil>|<nil>
RS:1|1;2|1;3|1;<nil>|1
RS:1|1;2|1;<nil>|2
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t2.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1;2;3;<nil>
RS:<nil>
RS:<nil>
RS:1|a|1|<nil>;2|b|2|<nil>;3|<nil>|<nil>|<nil>;<nil>|d|4|<nil>
RS:
RS:1|1|a;2|2|b;3|<nil>|<nil>;<nil>|4|d
RS:1|1|A;2|3|c;4|4|d;<nil>|1|<nil>
RS:<nil>|<nil>|<nil>|1|1|A;<nil>|<nil>|<nil>|2|3|c;<nil>|<nil>|<nil>|4|4|d;<nil>|<nil>|<nil>|<nil>|1|<nil>
RS:1|1|a|1|A|1|1;2|2|b|3|c|2|2
ERR: 1052 Column 'b' in from clause is ambiguous
ERR: 1052 Column 'b' in from clause is ambiguous
RS:1|1|a|1|A|1|1;2|2|b|3|c|2|2
RS:1|1|a|1|A|1|1;2|2|b|3|c|2|2;3|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|4|d|<nil>|<nil>|<nil>|<nil>
RS:1|1|a|1|A|1|1;2|2|b|3|c|2|2;3|<nil>|<nil>|<nil>|<nil>|1|5;<nil>|4|d|<nil>|<nil>|<nil>|<nil>
RS:1;2;<nil>;<nil>
RS:1|1|1;2|2|2;3|<nil>|3;4|<nil>|<nil>
ERR: 1060 Duplicate column name 'a'
RS:1|1|A;2|3|c
RS:d|d|d
RS:<nil>|<nil>|<nil>;a|a|<nil>;b|b|<nil>;d|d|d
RS:1;2;<nil>
RS:1;3;3;<nil>
ERR: 1060 Duplicate column name 'b'
RS:1|1|1|1;2|2|2|2
RS:1|1;2|2;3|3;3|<nil>;4|4;<nil>|<nil>
OK
RS:1|1|1;2|2|3;3|<nil>|<nil>;<nil>|4|<nil>
RS:v|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v` (`a`, `x`, `y`) AS SELECT `a` AS `a`,`t1`.`b` AS `x`,`t2`.`b` AS `y` FROM `test`.`t1` LEFT JOIN `test`.`t2` USING (`a`)|utf8mb4|utf8mb4_bin
OK
RS:v2|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v2` (`a`, `b`, `c`) AS SELECT `test`.`t2`.`a` AS `a`,`test`.`t2`.`b` AS `b`,`test`.`t2`.`c` AS `c` FROM `test`.`t1` NATURAL RIGHT JOIN `test`.`t2`|utf8mb4|utf8mb4_bin
RS:1|1|A;2|3|c;4|4|d;<nil>|1|<nil>
OK
RS:1;2;<nil>;<nil>
OK
RS:2|2|b;3|<nil>|<nil>;<nil>|4|d
OK
RS:2|2|2;3|<nil>|n;<nil>|4|n
