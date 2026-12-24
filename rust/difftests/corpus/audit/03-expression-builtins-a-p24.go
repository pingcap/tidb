-- gorun 2d5f0e4a879e
OK
OK
RS:127.0.0.1|0|0;2001:db8::1:0:0:1|0|0;::ffff:1.2.3.4|1|0;<nil>|0|0
OK
RS:127.0.0.1;2001:db8::1:0:0:1;::ffff:1.2.3.4;<nil>
OK
RS:0;0;0;1
RS:255.2.3.4|127.0.0.1|255.2.3.4|FF020304|1|1
ERR: 1139 Got error 'error parsing regexp: invalid UTF-8: `�`' from regexp
RS:["base64:type253:/w=="]|{"a": "base64:type253:/w=="}|BLOB|255|255|255|FF0000
RS:<nil>
RS:<nil>
RS:FF|C4E3|中
OK
RS:1|1|10|11
RS:5|1
RS:5
RS:18446744073709551615|7
RS:7
OK
RS:1|1
OK
RS:2|1
RS:1;2
RS:2|-1
OK
RS:101
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select tidb_decode_plan('x'),tidb_decode_plan(null)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select tidb_decode_plan(''),tidb_decode_binary_plan(''),tidb_decode_binary_plan('x'),tidb_decode_binary_plan(null)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select tidb_decode_key('74800000000000003f5f7280000000000000ff'),tidb_decode_key('zz'),tidb_decode_key(''),tidb_decode_key('7480000000000000ff')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select tidb_decode_sql_digests('x'),tidb_decode_sql_digests('[1,null]'),tidb_decode_sql_digests(null),tidb_decode_sql_digests('{}'),tidb_decode_sql_digests('')"
ERR: 1105 encoding/hex: invalid byte: U+007A 'z'
RS:[{"key":"74800000000000ffff5f72ffffff","mvcc":{"info":{}}}]
RS:-1 bytes|1023 bytes|1.00 KiB|86.74 EiB|1.30e+282 EiB|<nil>|-4.88 KiB|1 ns|1.00 us|-10.00 s|1.16e+16 d|<nil>|1 bytes
