-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 43 near "'2' preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 44 near "'2x' preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "-1 preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "-0.4 preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "-0.6 preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 44 near "null preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 42 near "+1 preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "i preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 41 near "(select 1) preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 42 near "@x preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 42 near "'2' preceding) from w"
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 40 near "-1 preceding) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 43 near "null preceding) from w"
RS:1|0;2|2;3|<nil>;4|6;5|-1
RS:1|6;2|7;3|<nil>;4|6;5|6
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>;5|<nil>
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>;5|<nil>
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 3596 Window '<unnamed window>': INTERVAL can only be used with RANGE frames.
ERR: 3589 Window '<unnamed window>' with RANGE frame has ORDER BY expression of numeric type, INTERVAL bound value not allowed.
ERR: 3588 Window '<unnamed window>' with RANGE frame has ORDER BY expression of datetime type. Only INTERVAL bound value allowed.
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
RS:1|1;2|3;3|2;4|4;5|3
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
RS:1|1;2|2;3|<nil>;4|4;5|-1
RS:1|3;2|3;3|<nil>;4|<nil>;5|-1
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>;5|<nil>
RS:1|-1;2|-1;3|<nil>;4|2;5|<nil>
ERR: 1690 BIGINT UNSIGNED value is out of range in '(test.w.u - 1)'
ERR: 1690 BIGINT UNSIGNED value is out of range in '(test.w.u + 1)'
ERR: 1690 BIGINT UNSIGNED value is out of range in '(test.w.u + 1)'
ERR: 1690 DOUBLE value is out of range in '(test.w.f - 1e+308)'
RS:1|2;2|2;3|1;4|1;5|1
RS:1|1;2|1;3|1;4|1;5|1
ERR: 1235 This version of TiDB doesn't yet support 'GROUPS'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 90 near "exclude current row) from w"
ERR: 1235 This version of TiDB doesn't yet support 'IGNORE NULLS'
ERR: 1235 This version of TiDB doesn't yet support 'FROM LAST'
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>;5|<nil>
ERR: 1210 Incorrect arguments to nth_value
ERR: 1210 Incorrect arguments to nth_value
RS:<nil>;<nil>;<nil>;<nil>;<nil>
ERR: 1210 Incorrect arguments to nth_value
ERR: 1210 Incorrect arguments to nth_value
ERR: 1210 Incorrect arguments to nth_value
ERR: 1210 Incorrect arguments to ntile
RS:<nil>;<nil>;<nil>;<nil>;<nil>
ERR: 1210 Incorrect arguments to ntile
ERR: 1210 Incorrect arguments to ntile
RS:1|2|3;2|2|4;3|1|1;4|3|5;5|1|2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near "-1) over (order by i) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 18 near "null) over (order by i) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 15 near "i) over (order by i) from w"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 16 near "'1') over (order by i) from w"
RS:1|-1|2024-02-29 00:00:00|2.20|2|12345678;2|1|9999-12-31 00:00:00|99999999.99|18446744073709551615|12345678;3|zz|2023-02-28 00:00:00|-5.00|0|12345678;4|2|2020|3.14159|-1|12345678;5|<nil>|2024-01-31 00:00:00|1.10|1|12345678
RS:1|2.5|2021|-1;2|-100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000|2155|1;3|100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000|1901|1.6;4|18446744073709552000|x|2;5|1.5|2020|<nil>
RS:1|<nil>|<nil>;2|<nil>|<nil>;3|<nil>|<nil>;4|<nil>|<nil>;5|<nil>|<nil>
ERR: 1235 This version of TiDB doesn't yet support 'group_concat as window function'
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "over () from w"
ERR: 1235 This version of TiDB doesn't yet support '<window function>(DISTINCT ..)'
ERR: 3593 You cannot use the window function 'row_number' in this context.'
ERR: 3594 You cannot use the alias 'r' of an expression containing a window function in this context.'
RS:-1|-1.0000;1|1.0000;2|2.0000;4|4.0000;<nil>|<nil>
RS:-1;1;2;4;<nil>
ERR: 3581 A window which depends on another cannot define partitioning.
ERR: 3582 Window 'w1' has a frame definition, so cannot be referenced by another window.
ERR: 3583 Window '<unnamed window>' cannot inherit 'w1' since both contain an ORDER BY clause.
ERR: 3579 Window name 'w2' is not defined.
ERR: 3580 There is a circularity in the window dependency graph.
ERR: 3591 Window 'w1' is defined twice.
RS:1;2;3;4;5
RS:1;2;3;4;5
RS:<nil>|<nil>;A|3;a|4;b|6;|4
ERR: 3593 You cannot use the window function 'row_number' in this context.'
RS:1
RS:1
OK
OK
RS:1|1;2|3;3|<nil>;4|4;5|-1
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
RS:1|1;2|2;3|<nil>;4|4;5|-1
OK
RS:1|0;2|3;3|<nil>;4|6;5|-1
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
ERR: 3586 Window '<unnamed window>': frame start or end is negative, NULL or of non-integral type
RS:1|1;2|2;3|<nil>;4|4;5|-1
OK
RS:1|<nil>|1|2;2|<nil>|1|4;3|<nil>|1|-1;4|<nil>|1|1;5|<nil>|1|1
RS:1|<nil>|1|2;2|<nil>|1|4;3|<nil>|1|-1;4|<nil>|1|1;5|<nil>|1|1
RS:1|<nil>|<nil>|2;2|<nil>|<nil>|4;3|<nil>|<nil>|-1;4|<nil>|<nil>|1;5|<nil>|<nil>|1
RS:1|<nil>|1|1;2|<nil>|1|2;3|<nil>|1|<nil>;4|<nil>|1|4;5|<nil>|1|-1
ERR: 1210 Incorrect arguments to lead
RS:1|<nil>|1|2;2|<nil>|1|4;3|<nil>|1|-1;4|<nil>|1|z;5|<nil>|1|1
