-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
OK
ERR: 1146 Table 'test.t2' doesn't exist
OK
OK
RS:5
RS:-1
OK
RS:Warning|1062|Duplicate entry '1' for key 't.a'
RS:1
OK
RS:1
OK
RS:2|2;3|3
RS:2|2;3|3
OK
RS:2|2;3|3;4|4
OK
OK
OK
RS:1|101;2|2;3|3;4|4;5|10
OK
ERR: 1062 Duplicate entry '10' for key 't.a'
OK
OK
OK
RS:
OK
OK
ERR: 1235 function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
OK
RS:10|12;1|101;2|2;3|3;4|4;5|10
OK
ERR: 1235 function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1062 Duplicate entry '12' for key 't.a'
ERR: 1235 function READ ONLY has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1062 Duplicate entry '12' for key 't.a'
OK
OK
OK
RS:12;77
ERR: 1105 can not get 'tikv_gc_safe_point'
ERR: 1062 Duplicate entry '12' for key 't.a'
RS:10|12;13|77;1|101;2|2;3|3;4|4;5|10
OK
OK
ERR: 8113 Schema change caused error: [schema:1146]Table 'test.t' doesn't exist
OK
OK
OK
OK
OK
RS:Warning|1366|Incorrect int value: '15abc' for column 'a' at row 1
OK
OK
ERR: 1366 Incorrect int value: '16abc' for column 'a' at row 1
RS:Error|1366|Incorrect int value: '16abc' for column 'a' at row 1
OK
OK
OK
OK
OK
OK
OK
OK
RS:20
OK
OK
ERR: 1193 Unknown system variable 'in_transaction'
OK
OK
OK
RS:
OK
OK
OK
RS:0|5
RS:10|12;13|77;15|15;16|20;1|101;2|2;3|3;4|4;5|10
RS:-1
RS:1
OK
RS:
RS:-1
OK
ERR: 8111 Prepared statement not found
RS:0
OK
RS:20|1
OK
OK
RS:21
OK
OK
OK
OK
RS:23
OK
RS:55
OK
OK
RS:56
