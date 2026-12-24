-- gorun 2d5f0e4a879e
OK
OK
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:1;2;3;4;5;6;7
RS:4;5;6;7
RS:
RS:1;2;3
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
OK
ERR: 3636 Recursive query aborted after 1 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 1 iterations. Try increasing @@cte_max_recursion_depth to a larger value
RS:1
RS:
OK
ERR: 3636 Recursive query aborted after 2 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 3636 Recursive query aborted after 2 iterations. Try increasing @@cte_max_recursion_depth to a larger value
OK
RS:Warning|1292|Truncated incorrect cte_max_recursion_depth value: '-1'
RS:0
OK
RS:Warning|1292|Truncated incorrect cte_max_recursion_depth value: '4294967296'
RS:4294967295
OK
RS:1;2;3;4;5
RS:1|a;2|a;3|a;4|a;5|a
RS:1|a;2|ab;3|abb;4|abbb;5|abbbb
RS:1|a;2|ab;3|abb;4|abb;5|abb
RS:Warning|1406|Data Too Long, field len 3, data len 4;Warning|1406|Data Too Long, field len 3, data len 4
RS:1;2;3;4;5
RS:0.0;0.1;0.3;1.0
ERR: 1690 BIGINT value is out of range in '(Column#3 * 100000000000)'
ERR: 3636 Recursive query aborted after 1001 iterations. Try increasing @@cte_max_recursion_depth to a larger value
ERR: 1054 Unknown column 'a' in 'where clause'
RS:1;2;3;4;5;<nil>
RS:1;1;2;2;2;3;3;3;3;4;4;4;4;5;<nil>
RS:1|2;2|2;2|3;3|3;3|<nil>;4|<nil>;5|1;<nil>|4
RS:1|2;2|2;2|3;3|3;3|<nil>;4|<nil>;5|1;<nil>|4
RS:1|a;2|a;2|b;3|A;3|b;4|A;5|c;<nil>|<nil>
RS:<nil>;A;a;b;c
RS:<nil>;a;b;c
RS:1;2;3;4;5;6;7
RS:1;2;3;4;4;5;5;6;6;6;7;7
RS:1;2;3;4;4;5;5;6;6;6;7;7
RS:1;3;5;7
RS:1|1;1|2;1|2;1|3;1|4;1|4;1|6;1|8;1|8;2|1;2|2;2|2;2|3;2|4;2|4;2|6;2|8;2|8;3|1;3|2;3|2;3|3;3|4;3|4;3|6;3|8;3|8
RS:2|1;3|2
RS:1;2
ERR: 3575 Recursive Common Table Expression 'x' can contain neither aggregation nor window functions in recursive query block
ERR: 1235 This version of TiDB doesn't yet support 'ORDER BY over UNION in recursive Common Table Expression'
ERR: 1235 This version of TiDB doesn't yet support 'SELECT DISTINCT in recursive query block of Common Table Expression'
ERR: 3575 Recursive Common Table Expression 'x' can contain neither aggregation nor window functions in recursive query block
ERR: 3575 Recursive Common Table Expression 'x' can contain neither aggregation nor window functions in recursive query block
ERR: 3577 In recursive query block of Recursive Common Table Expression 'x', the recursive table must be referenced only once, and not in any subquery
ERR: 3576 In recursive query block of Recursive Common Table Expression 'x', the recursive table must neither be in the right argument of a LEFT JOIN, nor be forced to be non-first with join order hints
ERR: 3577 In recursive query block of Recursive Common Table Expression 'x', the recursive table must be referenced only once, and not in any subquery
ERR: 3573 Recursive Common Table Expression 'x' should contain a UNION
ERR: 3574 Recursive Common Table Expression 'x' should have one or more non-recursive query blocks followed by one or more recursive ones
ERR: 1353 In definition of view, derived table or common table expression, SELECT list and column names list have different column counts
RS:2|3|b|2.50;2|3|b|2.50;3|<nil>|A|<nil>;5|1|c|0.00;<nil>|4|<nil>|3.25
RS:1|4|4;2|3|3;3|<nil>|<nil>;5|1|1
RS:1|2;1|2;1|2;1|2;2|3;3|<nil>;5|1
RS:1|3;1|3;2|2;3|1;5|0;<nil>|0
RS:1|4;1|4;2|3;3|2;5|1;<nil>|1
RS:1|1,2,3,4;1|1,2,3,4;2|2,3,4;3|3,4;5|5;<nil>|<nil>
RS:1|1;1|1;2|6;3|18;5|75;<nil>|1
RS:7
OK
OK
OK
RS:103|<nil>|<nil>|<nil>;1|2|a|1.50;1|2|a|1.50;2|3|b|2.50;3|<nil>|A|<nil>;5|1|c|0.00;<nil>|4|<nil>|3.25
RS:6;7;8
RS:123456789|10
RS:1100087778366101931
ERR: 1690 BIGINT value is out of range in '(Column#5 + Column#6)'
RS:1;<nil>
ERR: 3577 In recursive query block of Recursive Common Table Expression 'f', the recursive table must be referenced only once, and not in any subquery
RS:1;10;20;3;30;40;5;50
RS:1;2;3;4;5;9
RS:1|a;2|z;3|z;4|z;5|z
OK
RS:1|a;2|z;3|z;4|z;5|z
RS:Warning|1406|Data Too Long, field len 1, data len 2;Warning|1406|Data Too Long, field len 1, data len 3;Warning|1406|Data Too Long, field len 1, data len 4
