-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:2|2;3|<nil>;4|3;<nil>|3
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1;2;3;3
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.s.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.s.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1;2;3
RS:1;2;3;<nil>
RS:1;<nil>;<nil>;<nil>
ERR: 1054 Unknown column 'b' in 'having clause'
RS:2;3
RS:2;3
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|2;3|3;<nil>|3
RS:3
ERR: 1054 Unknown column 'm' in 'where clause'
ERR: 8123 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'a'; this is incompatible with sql_mode=only_full_group_by
RS:5
ERR: 1055 Expression #1 of ORDER BY is not in GROUP BY clause and contains nonaggregated column '' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:2;3;3;<nil>
ERR: 3029 Expression #1 of ORDER BY contains aggregate function and applies to the result of a non-aggregated query
RS:1;2;3;<nil>
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t.b' which is not in SELECT list; this is incompatible with DISTINCT
RS:1;2;3;<nil>
RS:2;3;4;<nil>
RS:2;3;4;<nil>
ERR: 3029 Expression #1 of ORDER BY contains aggregate function and applies to the result of a non-aggregated query
ERR: 3066 Expression #1 of ORDER BY clause is not in SELECT list, contains aggregate function; this is incompatible with DISTINCT
RS:1;2;3;<nil>
ERR: 1105 Unknown column '2' in 'group statement'
ERR: 1056 Can't group on 'max(a)'
RS:1|2;2|<nil>;3|3;<nil>|3
ERR: 1054 Unknown column '2' in 'order clause'
ERR: 1054 Unknown column '0' in 'order clause'
RS:1|1|a|1.50;1|2|b|2.50;2|<nil>|c|<nil>;3|3|3|3.00;<nil>|3|<nil>|4.00
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|1|a|1.50|1;1|2|b|2.50|1;2|<nil>|c|<nil>|2;3|3|3|3.00|3;<nil>|3|<nil>|4.00|<nil>
ERR: 8122 Wildcard fields without any table name appears in wrong place
RS:1|1|a|1.50|1|1|1|1;1|2|b|2.50|1|1|1|1;2|<nil>|c|<nil>|1|2|2|2;3|3|3|3.00|<nil>|3|3|<nil>
ERR: 1051 Unknown table 'x'
ERR: 1052 Column 'a' in field list is ambiguous
ERR: 1054 Unknown column 't.a' in 'field list'
RS:1;1;2;3;<nil>
RS:1|1;1|1;2|2;3|3;<nil>|<nil>
ERR: 1052 Column 'b' in field list is ambiguous
ERR: 1052 Column 'a' in group statement is ambiguous
ERR: 1052 Column 'b' in field list is ambiguous
ERR: 1052 Column 'b' in field list is ambiguous
ERR: 1060 Duplicate column name 'a'
ERR: 1248 Every derived table must have its own alias
ERR: 1066 Not unique table/alias: 't'
ERR: 1066 Not unique table/alias: 't'
ERR: 1066 Not unique table/alias: 'q'
RS:1;1;1;1
RS:1|1;1|1;1|2;1|3;1|<nil>
ERR: 1111 Invalid use of group function
ERR: 1111 Invalid use of group function
ERR: 3593 You cannot use the window function 'sum' in this context.'
RS:1|1;2|<nil>;3|3;<nil>|3
RS:1|1
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|2;1|3;2|<nil>;3|4;<nil>|4
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|1;2|2;3|3;<nil>|<nil>
RS:1|1;2|<nil>;3|3;<nil>|3
ERR: 1242 Subquery returns more than 1 row
RS:1|4;2|<nil>;3|6;<nil>|6
RS:4
RS:1;1;1;1
RS:1
RS:1;3;<nil>
RS:1
RS:1|0;2|0;3|0;<nil>|0;<nil>|1
ERR: 3602 Argument #0 of GROUPING function is not in GROUP BY
RS:1|1|0|1.50;1|2|0|2.50;1|<nil>|1|4.00;2|<nil>|0|<nil>;2|<nil>|1|<nil>;3|3|0|3.00;3|<nil>|1|3.00;<nil>|3|0|4.00;<nil>|<nil>|1|4.00;<nil>|<nil>|3|11.00
RS:2|1|0|1.50;2|2|0|2.50;2|<nil>|0|4.00;3|<nil>|0|<nil>;3|<nil>|0|<nil>;4|3|0|3.00;4|<nil>|0|3.00;<nil>|3|0|4.00;<nil>|<nil>|0|4.00;<nil>|<nil>|1|11.00
ERR: 1111 Invalid use of group function
RS:<nil>|3;<nil>|9
RS:1|3;2|<nil>;3|3;<nil>|3;<nil>|9
RS:2|3;3|<nil>;4|3;<nil>|3;<nil>|9
ERR: 3602 Argument 1 of GROUPING function is not in GROUP BY
RS:1|3;2|<nil>;3|3;<nil>|3;<nil>|9
RS:1|3|2;2|<nil>|0;3|3|1;<nil>|3|0;<nil>|6|3
RS:1|1|3;1|1|3;2|2|<nil>;2|2|<nil>;3|3|3;3|3|3;<nil>|<nil>|3;<nil>|<nil>|3;<nil>|<nil>|9
