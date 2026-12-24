-- gorun 2d5f0e4a879e
OK
OK
RS:1|5;2|10;3|10;4|4
RS:1|6;2|5;3|5;4|10
RS:1|8;2|10;3|7;4|4
RS:1|5;2|10;3|10;4|4
RS:1|7;2|7;3|10;4|4
RS:1|7;2|6;3|10;4|4
RS:1|7;2|7;3|10;4|4
RS:1|7;2|7;3|10;4|4
RS:1|5;2|7;3|10;4|4
RS:1|5;2|10;3|10;4|4
RS:1|5;2|10;3|10;4|4
RS:1|10;2|9;3|7;4|4
RS:1|5;2|7;3|10;4|4
RS:1|7;2|6;3|10;4|4
RS:1|1;2|6;3|6;4|4
RS:1|6;2|5;3|5;4|4
RS:1|5;2|<nil>;3|<nil>;4|4
RS:1|6;2|6;3|6;4|4
RS:1|1;2|5;3|5;4|4
RS:1|3;2|3;3|3;4|4
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
RS:1|1;2|6;3|6;4|4
RS:1|1;2|5;3|5;4|4
RS:1|1;2|6;3|6;4|4
RS:1|3;2|2;4|4
ERR: 1690 BIGINT UNSIGNED value is out of range in '(test.w.bi - 5)'
ERR: 1690 BIGINT UNSIGNED value is out of range in '(test.w.bi + 5)'
RS:1|1;2|3;3|5;4|4
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 54 near "'1' preceding and current row) from w order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 52 near "-1 preceding and current row) from w order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 55 near "null preceding and current row) from w order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 53 near "id preceding and current row) from w order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 53 near "+1 preceding and current row) from w order by id"
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 52 near "+1 preceding and current row) from w order by id"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 53 near "'1' preceding and current row) from w order by id"
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
RS:1|10;2|10;3|10;4|10
RS:1|10;2|10;3|10;4|10
RS:1|1;2|3;3|6;4|10
ERR: 3589 Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed.
RS:1|1;2|3;3|6;4|10
RS:1|4|2020;2|3|2021;3|2|2021;4|1|<nil>
RS:1|10;2|10;3|10;4|10
ERR: 1235 This version of TiDB doesn't yet support 'GROUPS'
ERR: 1235 This version of TiDB doesn't yet support '<window function>(DISTINCT ..)'
ERR: 1235 This version of TiDB doesn't yet support 'FROM LAST'
ERR: 1235 This version of TiDB doesn't yet support 'IGNORE NULLS'
RS:1|1|1.0000;2|2|2.0000;3|5|2.5000;4|4|4.0000
ERR: 3581 A window which depends on another cannot define partitioning.
ERR: 3583 Window '<unnamed window>' cannot inherit 'w1' since both contain an ORDER BY clause.
ERR: 3582 Window 'w1' has a frame definition, so cannot be referenced by another window.
ERR: 3580 There is a circularity in the window dependency graph.
ERR: 3579 Window name 'w9' is not defined.
ERR: 1054 Unknown column 'nosuch' in 'window order by'
ERR: 3586 Window 'w1': frame start or end is negative, NULL or of non-integral type
ERR: 3591 Window 'W1' is defined twice.
RS:1|1|1|0.25|0|1|<nil>|<nil>|4;2|2|1|0.5|0.3333333333333333|2|a|1|1;3|3|2|1|0.6666666666666666|3|4|1|2;3|3|2|1|0.6666666666666666|99|1|1|3
ERR: 1210 Incorrect arguments to ntile
ERR: 1210 Incorrect arguments to nth_value
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 16 near "-1) over (order by id) from w"
RS:<nil>;<nil>;<nil>;<nil>
RS:1|<nil>|1;2|2020-01-01|1;4|2020-01-02|2
ERR: 8123 In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column 'id'; this is incompatible with sql_mode=only_full_group_by
RS:4
ERR: 3594 You cannot use the alias 's' of an expression containing a window function in this context.'
RS:1|1;2|3;3|6;4|10
RS:1|10;2|10;3|10;4|10
