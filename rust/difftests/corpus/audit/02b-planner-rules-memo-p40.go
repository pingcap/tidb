-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t2.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t2.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t2.c' which is not in SELECT list; this is incompatible with DISTINCT
RS:1;2
ERR: 3029 Expression #1 of ORDER BY contains aggregate function and applies to the result of a non-aggregated query
ERR: 3029 Expression #1 of ORDER BY contains aggregate function and applies to the result of a non-aggregated query
ERR: 3066 Expression #1 of ORDER BY clause is not in SELECT list, contains aggregate function; this is incompatible with DISTINCT
RS:1|3;2|3
ERR: 3066 Expression #1 of ORDER BY clause is not in SELECT list, contains aggregate function; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
RS:1;2
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
RS:1;2
RS:1;2
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.c' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.c' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.b' which is not in SELECT list; this is incompatible with DISTINCT
RS:1|1;2|1;3|2
RS:1
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column '' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 1054 Unknown column 'b' in 'order clause'
RS:1;2;3
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t2.a' which is not in SELECT list; this is incompatible with DISTINCT
RS:1;2;3
RS:1;2;3
ERR: 1055 Expression #2 of ORDER BY is not in GROUP BY clause and contains nonaggregated column '' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 3065 Expression #1 of ORDER BY clause is not in SELECT list, references column 'test.t1.a' which is not in SELECT list; this is incompatible with DISTINCT
ERR: 1055 Expression #1 of ORDER BY is not in GROUP BY clause and contains nonaggregated column '' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1054 Unknown column 'a' in 'having clause'
ERR: 8123 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'b'; this is incompatible with sql_mode=only_full_group_by
ERR: 8123 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'b'; this is incompatible with sql_mode=only_full_group_by
ERR: 8123 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'a'; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|1|1;2|1|1;3|2|1
RS:1;3
RS:1;3
ERR: 1054 Unknown column 't1.a' in 'having clause'
RS:1|1;2|2;3|3
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t1.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
