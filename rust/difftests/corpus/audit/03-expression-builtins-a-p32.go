-- gorun 2d5f0e4a879e
RS:20240229123456.0|-1.0|18446744073709551615.0|3.0|1.0|1.0|1.0
OK
RS:3|1|abc|<nil>|<nil>|<nil>
OK
RS:3|2.5|2.5
OK
RS:abc|03000000789C000300FCFF6162630300024D0127|20|3
RS:abc|03000000789C000300FCFF6162630300024D0127|20|3
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select to_seconds('2024-00-00'),week('839:00:00'),week('127.0.0.1'),weekday('127.0.0.1'),yearweek('839:00:00',null),yearweek('127.0.0.1',0),to_days('2024-00-00'),dayofyear('2024-00-00')"
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 8 near "@execute p3 using @d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 8 near "@execute p3 using @d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d,@d"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 8 near "@execute p3 using @f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f,@f"
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select to_seconds(s),week(s),weekday(s),yearweek(s,0),to_days(s),dayofyear(s),dayofweek(s),weekofyear(s),dayname(s),monthname(s),quarter(s),month(s),last_day(s) from z order by id"
ERR: 1292 Incorrect datetime value: '2024-00-00'
ERR: 1292 Incorrect datetime value: '0127-00-01'
RS:abc;é
OK
OK
RS:1|616263|3|616263;2|C3A9|2|FF;3||0|
OK
RS:abc
RS:abc|ab
OK
OK
ERR: 1406 Data too long for column 'b' at row 1
RS:
OK
RS:
OK
OK
RS:xyz
ERR: 1139 Got error 'Not support binary collation so far' from regexp
OK
