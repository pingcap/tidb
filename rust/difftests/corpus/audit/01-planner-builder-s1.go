-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1;18446744073709551615;2;<nil>
RS:1;1;1;18446744073709551615;2;<nil>
RS:18446744073709551615|zz;1|x;2|y;<nil>|<nil>
ERR: 1222 The used SELECT statements have a different number of columns
RS:1.5;2;2.5;<nil>
RS:2020-01-01 00:00:00;2021-01-01 00:00:00;<nil>
RS:1;2;<nil>;x;y
RS:1;2;2020-01-01 00:00:00;<nil>
ERR: 1054 Unknown column 'a' in 'order clause'
RS:<nil>
ERR: 1054 Unknown column 't.a' in 'order clause'
RS:1;18446744073709551615;2;<nil>
ERR: 1054 Unknown column '2' in 'order clause'
RS:1;<nil>
RS:2;5
ERR: 1221 Incorrect usage of UNION and ORDER BY
ERR: 1221 Incorrect usage of UNION and LIMIT
RS:2;<nil>
ERR: 1105 TiDB do not support except all
RS:1
ERR: 1105 TiDB do not support intersect all
RS:1;1;1;2;<nil>
RS:1;1;2;<nil>
RS:1;2;<nil>
RS:1;1
RS:1;<nil>
RS:<nil>
RS:1;a
RS:1.0;1.5
RS:-1;1;18446744073709551615
RS:-1;1
RS:A;a
ERR: 1271 Illegal mix of collations for operation 'UNION'
RS:1;18446744073709551615;2;<nil>
RS:1;18446744073709551616;2;<nil>
RS:4
RS:1;1;1
RS:1;1;2
RS:1
ERR: 1242 Subquery returns more than 1 row
RS:1;<nil>
ERR: 1054 Unknown column 'b' in 'order clause'
RS:1;1
ERR: 1066 Not unique table/alias: '%-.192s'
ERR: 1353 In definition of view, derived table or common table expression, SELECT list and column names list have different column counts
RS:2|1
ERR: 1060 Duplicate column name 'a'
RS:1;2;3;4;5
RS:1;2;3
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:1;2;3;4;5
RS:3;4;5;6;7
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY over UNION in recursive Common Table Expression'
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
ERR: 1235 This version of TiDB doesn't yet support 'SELECT DISTINCT in recursive query block of Common Table Expression'
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
RS:1
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY / LIMIT in recursive query block of Common Table Expression (except within LATERAL subqueries)'
ERR: 3573 Recursive Common Table Expression 'c' should contain a UNION
ERR: 3574 Recursive Common Table Expression 'c' should have one or more non-recursive query blocks followed by one or more recursive ones
ERR: 3577 In recursive query block of Recursive Common Table Expression 'c', the recursive table must be referenced only once, and not in any subquery
ERR: 3577 In recursive query block of Recursive Common Table Expression 'c', the recursive table must be referenced only once, and not in any subquery
ERR: 3577 In recursive query block of Recursive Common Table Expression 'c', the recursive table must be referenced only once, and not in any subquery
ERR: 3576 In recursive query block of Recursive Common Table Expression 'c', the recursive table must neither be in the right argument of a LEFT JOIN, nor be forced to be non-first with join order hints
RS:1;2;2;3;3
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
ERR: 1222 The used SELECT statements have a different number of columns
RS:0;1
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:a;ab;abb;abbb
RS:1;2;3
ERR: 1235 This version of TiDB doesn't yet support 'EXCEPT between seed part and recursive part, hint: The operator between seed part and recursive part must bu UNION[DISTINCT] or UNION ALL'
RS:1;2;3;3;4
RS:1;2;3;3;4
RS:1;2;3;4
RS:1;2;2;3;3
ERR: 3574 Recursive Common Table Expression 'c' should have one or more non-recursive query blocks followed by one or more recursive ones
RS:1|2;1|3;1|4
RS:1;1;2;<nil>
ERR: 1146 Table 'test.c' doesn't exist
RS:9
RS:1;1
RS:4|1;4|1;4|2;4|<nil>
RS:1|1;1|1;1|1;1|1;2|2
RS:1|x|1.50|2020-01-01 00:00:00;1|x|1.50|2020-01-01 00:00:00;2|y|<nil>|<nil>
RS:1
RS:2
RS:1|x;1|x;2|y;<nil>|<nil>
RS:1;1
RS:1;1;2;<nil>
OK
RS:2;9;9;<nil>
OK
RS:2;<nil>
OK
RS:1;2;3
RS:2;7;<nil>
OK
RS:1;2;3
ERR: 3636 Recursive query aborted after 4 iterations. Try increasing @@cte_max_recursion_depth to a larger value
OK
ERR: 3636 Recursive query aborted after 1 iterations. Try increasing @@cte_max_recursion_depth to a larger value
OK
RS:2|<nil>|1;2|y|1;7|<nil>|1;7|<nil>|1;<nil>|<nil>|1;<nil>|<nil>|1;<nil>|<nil>|3
RS:2|0|1;7|0|1;<nil>|0|1;<nil>|1|3
ERR: 3602 Argument #0 of GROUPING function is not in GROUP BY
ERR: 1111 Invalid use of group function
RS:3|1;8|1;<nil>|1;<nil>|3
RS:<nil>
ERR: 3602 Argument 2 of GROUPING function is not in GROUP BY
RS:2|1;7|1;<nil>|1;<nil>|3
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near ",b) from t"
RS:9|4.5000|3|7|y|<nil>
RS:y
RS:2y
ERR: 1054 Unknown column '2' in 'order clause'
ERR: 1054 Unknown column '3' in 'order clause'
RS:<nil>;<nil>;y
RS:2|y;7|<nil>;<nil>|<nil>
ERR: 1111 Invalid use of group function
ERR: 1111 Invalid use of group function
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:2|2;7|7;<nil>|<nil>
RS:7
ERR: 1111 Invalid use of group function
ERR: 3029 Expression #1 of ORDER BY contains aggregate function and applies to the result of a non-aggregated query
RS:1
RS:1
RS:3
RS:
RS:
RS:0
RS:
RS:
RS:
ERR: 1051 Unknown table ''
ERR: 1051 Unknown table ''
RS:1
RS:1
