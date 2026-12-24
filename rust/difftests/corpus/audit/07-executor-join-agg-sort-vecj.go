-- gorun 2d5f0e4a879e
OK
OK
RS:1|[1,2];2|[3,4];3|<nil>
RS:<nil>|<nil>;[1,2]|[1,2];[3,4]|[3,4]
RS:2
RS:1;2
RS:1;2;3
ERR: 1105 unsupport column type for pre-alloc 225
ERR: 1105 unsupport column type for pre-alloc 225
RS:1;2;3
RS:1;2
ERR: 1105 unsupport column type for pre-alloc 225
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.j' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.k' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1;3
RS:2;4
RS:1;3
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.k' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.g' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.k' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.k' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1054 Unknown column 'k' in 'having clause'
ERR: 1055 Expression #1 of ORDER BY is not in GROUP BY clause and contains nonaggregated column '' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
