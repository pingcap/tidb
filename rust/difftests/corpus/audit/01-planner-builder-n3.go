-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 8122 Wildcard fields without any table name appears in wrong place
ERR: 8122 Wildcard fields without any table name appears in wrong place
RS:1|1|a|1.50|2020-01-01 00:00:00|1|1|1;1|1|a|1.50|2020-01-01 00:00:00|2|2|2;1|2|b|2.50|2020-01-02 00:00:00|1|1|1;1|2|b|2.50|2020-01-02 00:00:00|2|2|2;3|3|3|3.00|2020-01-07 00:00:00|3|4|4
RS:1|1|a|1.50|2020-01-01 00:00:00|1|1;1|2|b|2.50|2020-01-02 00:00:00|2|2;3|3|3|3.00|2020-01-07 00:00:00|4|4
ERR: 1054 Unknown column 'zz' in 'from clause'
ERR: 1054 Unknown column 'c' in 'from clause'
RS:1|1|a|1.50|2020-01-01 00:00:00|1|1;1|2|b|2.50|2020-01-02 00:00:00|2|2;3|3|3|3.00|2020-01-07 00:00:00|4|4
RS:1|1|a|1.50|2020-01-01 00:00:00|1|1;1|2|b|2.50|2020-01-02 00:00:00|2|2;2|<nil>|c|<nil>|<nil>|<nil>|<nil>;3|3|3|3.00|2020-01-07 00:00:00|4|4;<nil>|3|<nil>|4.00|2020-01-05 00:00:00|<nil>|<nil>
RS:1|1|1|1|a|1.50|2020-01-01 00:00:00;1|2|2|2|b|2.50|2020-01-02 00:00:00;3|3|4|4|3|3.00|2020-01-07 00:00:00;<nil>|3|3|<nil>|<nil>|<nil>|<nil>
RS:1|1|1;1|1|1;3|3|3;<nil>|<nil>|<nil>
RS:1|1|1;1|1|1;1|1|1;1|1|1;2|2|<nil>;3|3|3;<nil>|<nil>|<nil>
RS:1|1|a|1.50|2020-01-01 00:00:00|1|1|1|1;1|1|a|1.50|2020-01-01 00:00:00|1|2|2|2;1|2|b|2.50|2020-01-02 00:00:00|1|1|1|1;1|2|b|2.50|2020-01-02 00:00:00|1|2|2|2;3|3|3|3.00|2020-01-07 00:00:00|3|3|4|4
RS:1|1|1|1|1|1|a|1.50|2020-01-01 00:00:00;1|2|2|2|1|2|b|2.50|2020-01-02 00:00:00;3|3|4|4|3|3|3|3.00|2020-01-07 00:00:00
RS:1|1|a|1.50|2020-01-01 00:00:00|1|a|1.50|2020-01-01 00:00:00|1|1|1;1|1|a|1.50|2020-01-01 00:00:00|1|a|1.50|2020-01-01 00:00:00|2|2|2;1|1|a|1.50|2020-01-01 00:00:00|2|b|2.50|2020-01-02 00:00:00|1|1|1;1|1|a|1.50|2020-01-01 00:00:00|2|b|2.50|2020-01-02 00:00:00|2|2|2;1|2|b|2.50|2020-01-02 00:00:00|1|a|1.50|2020-01-01 00:00:00|1|1|1;1|2|b|2.50|2020-01-02 00:00:00|1|a|1.50|2020-01-01 00:00:00|2|2|2;1|2|b|2.50|2020-01-02 00:00:00|2|b|2.50|2020-01-02 00:00:00|1|1|1;1|2|b|2.50|2020-01-02 00:00:00|2|b|2.50|2020-01-02 00:00:00|2|2|2;3|3|3|3.00|2020-01-07 00:00:00|3|3|3.00|2020-01-07 00:00:00|3|4|4
ERR: 1052 Column 'b' in from clause is ambiguous
ERR: 1052 Column 'a' in from clause is ambiguous
ERR: 1052 Column 'a' in field list is ambiguous
ERR: 1052 Column 'b' in field list is ambiguous
RS:0
ERR: 1229 Variable 'tidb_enable_noop_variables' is a GLOBAL variable and should be set with SET GLOBAL
ERR: 1193 Unknown system variable 'query_cache_size'
ERR: 1193 Unknown system variable 'query_cache_type'
RS:Error|1193|Unknown system variable 'query_cache_type'
ERR: 1193 Unknown system variable 'query_cache_type'
ERR: 1229 Variable 'tidb_enable_noop_variables' is a GLOBAL variable and should be set with SET GLOBAL
ERR: 1193 Unknown system variable 'tidb_opt_cartesian_bcj'
ERR: 3591 Window 'w' is defined twice.
ERR: 3580 There is a circularity in the window dependency graph.
ERR: 3579 Window name 'w1' is not defined.
ERR: 3579 Window name 'w1' is not defined.
RS:1;2;3;4;5
ERR: 3581 A window which depends on another cannot define partitioning.
ERR: 3583 Window '<unnamed window>' cannot inherit 'w' since both contain an ORDER BY clause.
RS:1;2;2;3;<nil>
ERR: 3582 Window 'w' has a frame definition, so cannot be referenced by another window.
RS:1;2;2;3;<nil>
ERR: 3596 Window '<unnamed window>': INTERVAL can only be used with RANGE frames.
ERR: 3596 Window '<unnamed window>': INTERVAL can only be used with RANGE frames.
RS:1;2;2;3;<nil>
ERR: 3589 Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed.
ERR: 3588 Window '<unnamed window>' with RANGE frame has ORDER BY expression of datetime type. Only INTERVAL bound value allowed.
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 37 near "-1 preceding) from t"
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 40 near "null preceding) from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 37 near "a preceding) from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 38 near "a preceding) from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 38 near "-1 preceding) from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "null preceding) from t"
ERR: 3584 Window '<unnamed window>': frame start cannot be UNBOUNDED FOLLOWING.
ERR: 3585 Window '<unnamed window>': frame end cannot be UNBOUNDED PRECEDING.
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
RS:2;3;3;5;<nil>
RS:<nil>;<nil>;<nil>;<nil>;<nil>
RS:<nil>;<nil>;<nil>;<nil>;<nil>
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 55 near "following) from t"
ERR: 1235 This version of TiDB doesn't yet support 'GROUPS'
ERR: 3593 You cannot use the window function 'row_number' in this context.'
ERR: 1055 Expression #1 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.a' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 3593 You cannot use the window function 'row_number' in this context.'
ERR: 3593 You cannot use the window function 'row_number' in this context.'
ERR: 3593 You cannot use the window function 'row_number' in this context.'
RS:3
RS:1;1;2;3;<nil>
RS:1|3;1|4;2|5;3|2;<nil>|1
ERR: 3594 You cannot use the alias 'r' of an expression containing a window function in this context.'
RS:1|6;2|6;3|9;<nil>|3
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.t.b' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|2;2|1;3|3;<nil>|3
ERR: 1210 Incorrect arguments to ntile
RS:<nil>;<nil>;<nil>;<nil>;<nil>
ERR: 1210 Incorrect arguments to ntile
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 16 near "-1) over () from t"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 19 near "null) over () from t"
RS:1;1;2;3;x
RS:1;1;2;3;3
RS:1;1;2;3;<nil>
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near "a) over (order by a, b) from t"
ERR: 1210 Incorrect arguments to nth_value
RS:<nil>;<nil>;<nil>;<nil>;<nil>
RS:1;1;1;1;<nil>
ERR: 1235 This version of TiDB doesn't yet support 'FROM LAST'
ERR: 1235 This version of TiDB doesn't yet support 'IGNORE NULLS'
RS:3|1;3|2;3|3;3|3;3|<nil>
RS:0.2|0|1;0.6|0.25|2;0.6|0.25|2;0.8|0.75|3;1|1|4
ERR: 1235 This version of TiDB doesn't yet support '<window function>(DISTINCT ..)'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "over (order by b) from t"
ERR: 1235 This version of TiDB doesn't yet support 'group_concat as window function'
RS:[null, "a", "b", "c", "3"];[null, "a", "b", "c"];[null, "a", "b"];[null, "a"];[null]
ERR: 3158 JSON documents may not contain NULL member names.
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 36 near "over () from t"
RS:0.4714045207910317|0.2222222222222222|0.9166666666666666;0.5|0.25|0.9166666666666666;0.82915619758885|0.6875|0.9166666666666666;0.82915619758885|0.6875|0.9166666666666666;0|0|0.9166666666666666
RS:0|3|1;0|3|1;0|3|2;0|3|3;2|2|2
RS:3|3;b|3;b|3;c|3;c|3
RS:2.000000;2.750000;3.166667;3.166667;<nil>
RS:2.333333;3.166667;3.166667;4.000000;<nil>
RS:1;1;2;2;2
RS:1;1;2;2;2
RS:1|1|1|4;1|2|2|4;2|<nil>|1|4;3|3|1|4;<nil>|3|1|4
RS:1;2;3;4;5
ERR: 1054 Unknown column 'zz' in 'window order by'
RS:1;1;1;1;1
