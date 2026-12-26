-- 30
select timestamp(x'ff')
select time(x'ff')
select unix_timestamp(x'ff')
select addtime(x'ff','1:0:0')
select addtime('1:0:0',x'ff')
select subtime(x'ff','1:0:0')
select timediff(x'ff','1:0:0')
select timestamp(x'ff','1:0:0')
select timestamp('2020-01-01',x'ff')
select sec_to_time(x'ff')
select from_unixtime(x'ff')
select cast(x'ff' as datetime(6))
select tidb_encode_sql_digest(x'ff')
select tidb_encode_sql_digest(x'73656c65637420ff')
select tidb_encode_sql_digest('select 1')
select tidb_decode_sql_digests(x'ff')
create table b30(id int primary key, b varbinary(10), s varchar(100))
insert into b30 values(1,x'ff','')
select timestamp(b),time(b),unix_timestamp(b),addtime(b,'1:0:0'),timediff(b,'1:0:0') from b30
update b30 set s=tidb_encode_sql_digest(b)
select s from b30
select tidb_encode_sql_digest(b) from b30
-- 31
select regexp_instr('a','a',1,1,5)
select regexp_instr('a','a',1,1,-1)
create table k31(s varchar(10), n int, u bigint unsigned)
insert into k31 values('abc',5,18446744073709551615)
select regexp_replace(s,'(b)','\\3') from k31
select regexp_replace('abc','(b)','\\3')
select regexp_replace('abc','(b)','\\3',1,1)
select regexp_replace('abc','b','\\1')
select regexp_replace(s,'b','\\1') from k31
select regexp_replace(s,'b','\\1',1,1) from k31
select regexp_replace(s,'(b)','\\3',1,1) from k31
select regexp_instr('a','a',18446744073709551615)
select regexp_instr(s,'a',1,1,n) from k31
select regexp_instr(s,'a',u) from k31
select regexp_instr(s,'a',1,u) from k31
select regexp_substr('a','a',18446744073709551615)
select regexp_replace('a','a','b',18446744073709551615)
select regexp_replace('a','a','b',1,18446744073709551615)
select regexp_substr('a','a',1,18446744073709551615)
set tidb_enable_vectorized_expression=0
select regexp_replace(s,'(b)','\\3') from k31
select regexp_instr(s,'a',1,1,n) from k31
set tidb_enable_vectorized_expression=default
-- 32
create table e32(id int primary key, s varchar(30), dt datetime, d date, st set('a','b','c'), en enum('abc','1'), f float,s2 varchar(30))
insert into e32 values(1,'-12.5abc','2020-01-01','2020-01-01','a,b','abc',1,'-10:11:12')
select cast('-12.5abc' as datetime)
select cast('12.5abc' as datetime)
select cast('1.5' as datetime)
select cast('abc' as datetime)
select cast('20200101.5abc' as datetime)
select cast('-12.5abc' as date)
select cast('-12.5abc' as time)
select dt>'-12.5abc' from e32
select (dt,s)=(s,dt) from e32
select cast('-5abc' as unsigned)
select cast('-10:11:12' as unsigned)
select cast('-abc' as unsigned)
select cast('-0abc' as unsigned)
select cast('-5' as unsigned)
select cast('-5.6' as unsigned)
select cast('-0.4' as unsigned)
select cast('-99999999999999999999' as unsigned)
select cast('-99999999999999999999x' as unsigned)
select cast('99999999999999999999x' as unsigned)
select cast(' -5 ' as unsigned)
select cast('-5e1' as unsigned)
select cast('-5abc' as signed)
select cast(s as unsigned) from e32
select cast(s2 as unsigned) from e32
insert into e32(id) values(cast('-5' as unsigned))
update e32 set s2=cast('-5' as unsigned)
select '1e500' div 2, -1e300 div '-1'
select '1e500' div 2
select -1e300 div '-1'
select 1e308 div 3
select 1e80 div 1e80
select '1e80' div '1e80'
select 1e500 div 3
select date_add(s, interval 1 day) from e32
select date_add('-12.5abc', interval 1 day)
-- 35
create table q35(id int primary key,s varchar(20),d decimal(20,4),i int, j json, t time, dt datetime)
insert into q35 values(1,'a,B',-9999999999999999.9999,null,'"x"','1:2:3','2020-01-01 4:5:6')
update q35 set i=minute(s)
update q35 set i=hour(s)
update q35 set i=second(s)
update q35 set i=microsecond(s)
update q35 set i=minute(t)
update q35 set i=hour(dt)
update q35 set i=hour(d)
update q35 set i=hour(j)
update q35 set i=hour('a')
insert into q35(id,i) select 3,minute(s) from q35 where id=1
delete from q35 where minute(s)=1
delete from q35 where hour(s)=1
select hour(s),minute(s),second(s),microsecond(s) from q35
insert into q35(id,i) values(7,bit_count(3.4e38))
insert into q35(id,i) values(8,hour('a'))
update q35 set i=bit_count(s)
update q35 set i=time_to_sec(s)
update q35 set i=bit_count(1e30)
update q35 set i=bit_count(99999999999999999999999999999)
create table z35(u bigint unsigned, i bigint)
insert into z35 values(0,9223372036854775807)
select hour(u-1) from z35
select minute(u-1) from z35
select second(u-1) from z35
select microsecond(u-1) from z35
select minute(9223372036854775807+1)
select hour(exp(1000))
select bit_count(u-1) from z35
select bit_count(9223372036854775807+1)
select bit_count(i+1) from z35
select bit_count(exp(1000))
select bit_count(exp(i)) from z35
select bit_count(3.4e38)
select bit_count('abc')
select bit_count(99999999999999999999999999999)
select time_to_sec(u-1) from z35
select hour(json_extract('{','$')) from z35
select bit_count(json_extract('{','$')) from z35
select count(*) from z35 where minute(u-1) is null
select bit_count(u-1)+1 from z35 group by bit_count(u-1)
set tidb_enable_vectorized_expression=0
select hour(u-1),bit_count(u-1) from z35
set tidb_enable_vectorized_expression=default
-- 36
select version_with_update()
select version_with_update(1)
create table v36(s varchar(100) default (version_with_update()))
create table v36c(s varchar(100), check(s=version_with_update()))
create table v36g(s varchar(100), g varchar(100) as (version_with_update()))
create table v36i(s varchar(100), key((version_with_update())))
explain format='brief' select version_with_update() from z35
select collation(version_with_update()),coercibility(version_with_update()),charset(version_with_update())
select collation(version()),coercibility(version()),charset(version())
prepare p from 'select version_with_update()'
execute p
