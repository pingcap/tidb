create table k(id int primary key, dt datetime, tm time, da date, i int, s varchar(60), d decimal(65,0), dt2 datetime(6), v bigint)
insert into k values(1,'2024-01-31 10:00:00','10:00:00','2024-01-31',5,'-12.5abc',99999999999999999999999999999,null,9223372036854775807)
@select cast('-12.5abc' as datetime)
@select cast('2024-13-1' as date),cast('2024-02-30 1:1:1' as datetime),date('2024-13-01')
@select dt>'-12.5abc',dt='2024-02-30',dt in ('x'),greatest(dt,'x'),datediff('x',dt) from k
@select cast(v as time) from k
@select cast(9223372036854775807 as time),hour(99999999),cast(8395959 as time)
insert into k(id,tm) values(2,9999999)
-- expect-diff: open audit finding
insert into k(id,tm) select 2,v from k
-- expect-diff: open audit finding
update k set tm=cast(v as time)
-- expect-diff: open audit finding
update k set i=hour(v)
@select date_add('9999-12-31',interval 1 day),date_add(dt,interval 99999 year),addtime('9999-12-31 23:59:59','1:0:0') from k
insert into k(id,dt) values(3,date_add('9999-12-31',interval 1 day))
insert into k(id,dt) select 3,date_add(dt,interval 99999 year) from k
update k set dt=date_add(dt,interval 99999 year)
update k set dt=addtime(dt,'x')
@select date_add(d,interval 1 day) from k
@select timestamp(x'ff'),time(x'ff')
@select unix_timestamp(x'ff')
@select addtime(x'ff','1:0:0')
@select timediff(x'ff','1:0:0')
@select tidb_encode_sql_digest(x'ff')
@select cast('-10:11:12' as unsigned),cast('-5abc' as unsigned),cast('-5' as unsigned),cast('-5.7' as unsigned)
@select '1e500' div 2,-1e300 div '-1','a' div 1
@select sec_to_time(null),maketime(1,2,'a'),str_to_date('10.5','%s.%f'),str_to_date('10:11','%H:%i:%s.%f')
@select cast('1e500' as float),cast('1e500' as double),cast('1e40' as float)
@select get_lock('b','x'),get_lock(1,1.5)
@select (dt,s)=(s,dt) from k
@select dt between 'a' and 'b' from k
@select cast('1.23456789012345678e5' as decimal(20,15)),cast('1.23456789012345678e5' as double),'1.23456789012345678e5'+0,cast('12345678901234567890.5' as decimal(30,5))
@select json_extract(j2,'$.a b') from (select '{}' j2) x
@select json_type(s) from k
@select json_contains(s,'1') from k
@select json_object(s,1),json_object(tm,tm) from (select null s,null tm) x
@select regexp_like(s,'') from k
-- expect-diff: open audit finding
@select regexp_replace(s,'(b)','\\3') from k
@select regexp_like('a','a','x'),1
@select regexp_instr('a','a',18446744073709551615)
@select regexp_instr('a','a',1,1,5)
@select regexp_like('a','(')
@select regexp_like('a','a(?=b)'),1
@select regexp_like('a','*')
@select regexp_like('a','[z-a]')
@select regexp_like('a','a{1001}')
-- expect-diff: open audit finding
@select regexp_like('a','\\')
-- expect-diff: open audit finding
@select regexp_like('a','(?P<n>a)'),regexp_like('a','\\pL'),regexp_like('a\n','a$'),regexp_like('ab','a\\b'),regexp_like('é','\\w'),regexp_like('K','(?i)k'),regexp_like('ſ','(?i)s')
