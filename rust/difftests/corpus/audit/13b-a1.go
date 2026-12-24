-- gorun 2d5f0e4a879e
OK
OK
ERR: 1690 BIGINT value is out of range in '(Column#0 + 9223372036854775807)'
ERR: 1690 BIGINT value is out of range in '(Column#0 * 2)'
ERR: 1690 BIGINT value is out of range in '(Column#0 + 1)'
RS:1;2;3;4
RS:1;2;3
RS:Warning|1292|Truncated incorrect INTEGER value: 'a';Warning|1292|Truncated incorrect INTEGER value: 'b';Warning|1292|Truncated incorrect INTEGER value: 'c'
ERR: 1690 BIGINT value is out of range in '(Column#0 + Column#0)'
RS:4
RS:0
OK
ERR: 8274 tidb_max_keys_read limit exceeded
ERR: 8274 tidb_max_keys_read limit exceeded
ERR: 8274 tidb_max_keys_read limit exceeded
ERR: 8274 tidb_max_keys_read limit exceeded
RS:2
RS:1|1|a|1.10;2|9223372036854775807|b|2.20
RS:1|1|a|1.10;2|9223372036854775807|b|2.20;3|3|c|3.30
RS:1
RS:1
OK
RS:1
OK
