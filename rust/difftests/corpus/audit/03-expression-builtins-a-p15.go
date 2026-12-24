-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('-12.5abc' as datetime)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('2024-13-1' as date),cast('2024-02-30 1:1:1' as datetime),date('2024-13-01')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dt>'-12.5abc',dt='2024-02-30',dt in ('x'),greatest(dt,'x'),datediff('x',dt) from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(v as time) from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(9223372036854775807 as time),hour(99999999),cast(8395959 as time)"
ERR: 1292 Incorrect time value: '9999999' for column 'tm' at row 1
ERR: 1292 Truncated incorrect time value: '9223372036854775807'
ERR: 1690 Duration value is out of range in '9223372036854775807'
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('9999-12-31',interval 1 day),date_add(dt,interval 99999 year),addtime('9999-12-31 23:59:59','1:0:0') from k"
ERR: 1441 Datetime function: datetime field overflow
ERR: 1441 Datetime function: datetime field overflow
ERR: 1441 Datetime function: datetime field overflow
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(d,interval 1 day) from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select timestamp(x'ff'),time(x'ff')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select unix_timestamp(x'ff')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select addtime(x'ff','1:0:0')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select timediff(x'ff','1:0:0')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select tidb_encode_sql_digest(x'ff')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('-10:11:12' as unsigned),cast('-5abc' as unsigned),cast('-5' as unsigned),cast('-5.7' as unsigned)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select '1e500' div 2,-1e300 div '-1','a' div 1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sec_to_time(null),maketime(1,2,'a'),str_to_date('10.5','%s.%f'),str_to_date('10:11','%H:%i:%s.%f')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('1e500' as float),cast('1e500' as double),cast('1e40' as float)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select get_lock('b','x'),get_lock(1,1.5)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select (dt,s)=(s,dt) from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dt between 'a' and 'b' from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('1.23456789012345678e5' as decimal(20,15)),cast('1.23456789012345678e5' as double),'1.23456789012345678e5'+0,cast('12345678901234567890.5' as decimal(30,5))"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_extract(j2,'$.a b') from (select '{}' j2) x"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_type(s) from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_contains(s,'1') from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_object(s,1),json_object(tm,tm) from (select null s,null tm) x"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like(s,'') from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_replace(s,'(b)','\\3') from k"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','a','x'),1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_instr('a','a',18446744073709551615)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_instr('a','a',1,1,5)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','(')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','a(?=b)'),1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','*')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','[z-a]')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','a{1001}')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','\\')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_like('a','(?P<n>a)'),regexp_like('a','\\pL'),regexp_like('a\n','a$'),regexp_like('ab','a\\b'),regexp_like('é','\\w'),regexp_like('K','(?i)k'),regexp_like('ſ','(?i)s')"
