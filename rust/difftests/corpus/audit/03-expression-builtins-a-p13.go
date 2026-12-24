-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1
OK
RS:0.10000000149
OK
RS:1677:59:58.000000
OK
RS:2024-03-06 11:34:55
OK
RS:2024-01-31 12:34:59
ERR: 1292 Incorrect time value: '{10000 1 1 0 0 0 999999}'
RS:2024-01-31 12:34:59
OK
RS:-9223372036854775807
OK
RS:0000-00-00 00:00:00
OK
RS:0
OK
RS:0.1
ERR: 1292 Truncated incorrect time value: '01:02:1e-10'
RS:0.1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select truncate(bi,100000) from q"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select truncate(-9223372036854775807,-99999999999)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select truncate(-9223372036854775807,-19),truncate(-9223372036854775807,-100000),truncate(-123,-2147483649),truncate(-123,99999999999)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select round(-9223372036854775807,-19),round(123,-2147483649),truncate(123.45,2147483648),truncate(123.45,-2147483649),truncate(1.5e0,4294967297)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select addtime(t6,tm),addtime('838:59:59','1:0:0'),subtime('-838:59:59','1:0:0') from q"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id,unix_timestamp(f),unix_timestamp(d) from q"
