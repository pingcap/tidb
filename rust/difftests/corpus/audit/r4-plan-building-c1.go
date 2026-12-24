-- gorun 2d5f0e4a879e
OK
OK
RS:1;2;3;4;5
RS:2;3
RS:
RS:3;4;5
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY over UNION in recursive Common Table Expression'
RS:1;2;3;3;4;4;4;5;5;5
RS:1;2;3;4;5
RS:1;2;3;4;5
RS:1;2;3;4;5
ERR: 1235 This version of TiDB doesn't yet support 'EXCEPT between recursive part's selects, hint: The operator between recursive part's selects must bu UNION[DISTINCT] or UNION ALL'
ERR: 1235 This version of TiDB doesn't yet support 'EXCEPT between seed part and recursive part, hint: The operator between seed part and recursive part must bu UNION[DISTINCT] or UNION ALL'
ERR: 3574 Recursive Common Table Expression 'c' should have one or more non-recursive query blocks followed by one or more recursive ones
ERR: 3573 Recursive Common Table Expression 'c' should contain a UNION
ERR: 3577 In recursive query block of Recursive Common Table Expression 'c', the recursive table must be referenced only once, and not in any subquery
ERR: 3577 In recursive query block of Recursive Common Table Expression 'c', the recursive table must be referenced only once, and not in any subquery
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
ERR: 1235 This version of TiDB doesn't yet support 'SELECT DISTINCT in recursive query block of Common Table Expression'
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY over UNION in recursive Common Table Expression'
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY / LIMIT in recursive query block of Common Table Expression (except within LATERAL subqueries)'
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:a;ab;abb;abbb;abbbb
ERR: 1353 In definition of view, derived table or common table expression, SELECT list and column names list have different column counts
ERR: 1353 In definition of view, derived table or common table expression, SELECT list and column names list have different column counts
ERR: 1222 The used SELECT statements have a different number of columns
RS:1|a;1|a;1|b;1|b;2|c
ERR: 1066 Not unique table/alias: '%-.192s'
ERR: 1146 Table 'test.c' doesn't exist
RS:1|1|a|A
RS:1|1
RS:
RS:11
RS:11
RS:1;1
RS:1|3;1|3;2|3
RS:1;2;3;4;5
RS:1;2;3;4;5
RS:1;4;7
ERR: 3575 Recursive Common Table Expression 'c' can contain neither aggregation nor window functions in recursive query block
RS:1;2;3;4;5
ERR: 3576 In recursive query block of Recursive Common Table Expression 'c', the recursive table must neither be in the right argument of a LEFT JOIN, nor be forced to be non-first with join order hints
RS:1;101;102;2;3;4;5
RS:2|1;3|2;4|3;5|4
RS:1;2;5
RS:
RS:1;2;3
RS:3
RS:1|2;2|2;3|3
RS:1|5;2|5;3|5
RS:1|5;2|4;3|3
OK
RS:9
OK
RS:1;2;3;4;5
RS:1|1;2|1;3|2
OK
OK
OK
RS:
OK
RS:10|10|x|y;11|11|x|y;12|12|x|y
RS:1.5;2.5;3.5;4.5;5.5
ERR: 1690 BIGINT UNSIGNED value is out of range in '(Column#3 - 2)'
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:0;1;2
RS:1;2;3
RS:1;2;3
RS:1;2;3;4;5
