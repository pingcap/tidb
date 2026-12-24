-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 1242 Subquery returns more than 1 row
RS:1|0;1|0;2|0;3|1;5|1;<nil>|1
RS:1|18446744|3|1.5;1|18446744|3|1.5;2|18446744|2|1.5;3|18446744|1|<nil>;5|18446744|1|<nil>;<nil>|<nil>|0|3.25
OK
RS:1|18446744|3|1.5;1|18446744|3|1.5;2|18446744|2|1.5;3|18446744|1|<nil>;5|18446744|1|<nil>;<nil>|<nil>|0|3.25
ERR: 1242 Subquery returns more than 1 row
RS:1|1|0|1;1|1|0|1;2|<nil>|<nil>|1;3|0|1|1;5|<nil>|<nil>|1;<nil>|<nil>|<nil>|0
RS:5
RS:1;1
RS:3
RS:2;5
RS:2;5
RS:1|1|0;1|1|0;2|0|1;3|<nil>|<nil>;5|0|1;<nil>|<nil>|<nil>
RS:5
RS:1|0|<nil>|1|0|1|0;1|0|<nil>|1|0|1|0;2|0|1|1|0|1|0;3|0|1|1|0|1|0;5|0|1|<nil>|<nil>|1|0;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>
RS:1|1|0;1|1|0;2|1|0;3|1|0;5|1|0;<nil>|1|0
RS:1|1|0|0|1;1|1|0|0|1;2|1|0|0|1;3|1|0|0|1;5|1|0|0|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>
OK
RS:1|3;1|3;2|<nil>;3|<nil>;5|<nil>;<nil>|<nil>
RS:1|2|a|1.50|3;1|2|a|1.50|3;2|3|b|2.50|0;3|<nil>|A|<nil>|<nil>;5|1|c|0.00|<nil>;<nil>|4|<nil>|3.25|<nil>
RS:1|2|a|1.50|3;1|2|a|1.50|3;2|3|b|2.50|3;3|<nil>|A|<nil>|3;5|1|c|0.00|3
RS:1|3;1|3;2|<nil>;3|<nil>;5|2;5|3;<nil>|<nil>
ERR: 1242 Subquery returns more than 1 row
ERR: 1242 Subquery returns more than 1 row
ERR: 1242 Subquery returns more than 1 row
RS:1;1
RS:
ERR: 1242 Subquery returns more than 1 row
ERR: 1242 Subquery returns more than 1 row
OK
RS:1|3|a|1.50;1|3|a|1.50;2|0|b|2.50;3|<nil>|A|<nil>;5|<nil>|c|0.00;<nil>|<nil>|<nil>|3.25
ERR: 1242 Subquery returns more than 1 row
RS:12
RS:1|2;2|1;3|1
RS:1|2;2|1;3|1;5|1;<nil>|1
RS:3
RS:<nil>|<nil>|0|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>
RS:<nil>|<nil>|0|<nil>|18446744073709551615|0|0|<nil>|<nil>|0|<nil>|<nil>
RS:
ERR: 3158 JSON documents may not contain NULL member names.
RS:{"A": 3, "a": 1, "b": 2, "c": 5, "n": null}
RS:{"1": 3, "2": 0, "3": null, "5": null}
RS:["a", "b", "A", null, "c", "a"]|[1.5, 2.5, null, 3.25, 0.0, 1.5]
RS:{"{\"a\": 1}": 1}
RS:1;1;2;5;5;5
RS:46116860184273879035
ERR: 1690 DOUBLE value is out of range in '(Column#0 * 1e+308)'
RS:+Inf
RS:55340232221128654842
RS:110680464442257309690|18446744073709551615.0000
RS:599999999999999999999999999999999999999999999999999999999999999994
RS:99999999999999999999999999999999999999999999999999999999999999999.0000
ERR: 1105 Percentage value 0 is out of range [1, 100]
ERR: 1105 Percentage value 101 is out of range [1, 100]
ERR: 1105 Percentage value 0 is out of range [1, 100]
ERR: 1105 APPROX_PERCENTILE should take a constant expression as percentage argument
RS:<nil>|1.50|3
RS:0|3.25|3.25
OK
RS:a,a,
RS:Warning|1260|Some rows were cut by GROUPCONCAT(test.t.c)
RS:aaa-
RS:Warning|1260|Some rows were cut by GROUPCONCAT(Column#8)
RS:<nil>|<nil>;A|13||;b|20;c |7184
RS:Warning|1260|Some rows were cut by GROUPCONCAT(Column#8)
RS:c ,b
RS:a,A,|c ,B
ERR: 1235 This version of TiDB doesn't yet support 'group_concat as window function'
RS:Error|1235|This version of TiDB doesn't yet support 'group_concat as window function'
ERR: 1260 Some rows were cut by GROUPCONCAT(Column#12)
RS:1
OK
RS:Warning|1292|Truncated incorrect group_concat_max_len value: '3'
RS:4
RS:中�
RS:中�
RS:E4B8ADE6
OK
RS:<nil>
RS:11235
RS:718446744,13,12,20
RS:A,a,b,B,c |1A,1a,3B,2b,7c
ERR: 1054 Unknown column '3' in 'order clause'
RS:4|0|3|3
RS:1|5;2|0;3|<nil>;7|18446744;<nil>|18446753;<nil>|4
RS:0|1|<nil>|5|2|A,a;0|1|A|5|2|A,a;0|2|<nil>|0|1|b;0|2|b|0|1|b;0|3|<nil>|<nil>|1|B;0|3|B|<nil>|1|B;0|7|<nil>|18446744|1|c ;0|7|c |18446744|1|c ;0|<nil>|<nil>|4|1|<nil>;0|<nil>|<nil>|4|1|<nil>;1|<nil>|<nil>|18446753|6|B,b,A,a,c
RS:0|1|5;0|2|0;0|3|<nil>;0|7|18446744;0|<nil>|4;1|<nil>|18446753
RS:1|<nil>|18446753
ERR: 3602 Argument 4 of GROUPING function is not in GROUP BY
RS:1|5;2|0;3|<nil>;7|18446744;<nil>|18446753;<nil>|4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 43 near "sets((a),())"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 151 near "distinct a),json_arrayagg(distinct a) from s"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 23 near "distinct a) from s"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "distinct a) from s"
RS:1|2|A|1.5;2|0|b|2.5
RS:6
RS:1;2;3;7;<nil>
