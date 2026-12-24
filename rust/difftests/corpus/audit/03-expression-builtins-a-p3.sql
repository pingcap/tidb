create table d1(id int primary key, s varchar(20), i int, dt datetime, tm time(6), en enum('a','3'), j json, bi bigint, bu bigint unsigned, dd decimal(65,30), dx decimal(30,4), f double)
insert into d1 values(1,'abc',1,'2024-01-01','12:34:56.789','3','"x"',9223372036854775807,18446744073709551615,99999999999999999999999999999999999.999999999999999999999999999999,7.5,0.5),(2,'5x',2,'2024-02-29 10:00:00','23:59:59.9','a','18446744073709551615',-9223372036854775808,0,1.5,-7.5,-0.5)
create table d2 like d1
insert into d2 select * from d1
delete from d2 where id=1 and s
select count(*) from d2
delete from d2 where id=1 and sha1(s)
select count(*) from d2
delete from d2 where id=1 and charset(s)
select count(*) from d2
delete from d2 where sha1(s)
select count(*) from d2
delete from d2 where concat(s,'z')
select count(*) from d2
delete from d2 where i>0 and concat(s,'z')
select count(*) from d2
delete from d2 where i>0 and concat(s,'z')>0
select count(*) from d2
delete from d2 where s>0
select count(*) from d2
update d2 set i=5 where id=1 and concat(s,'z')
select id,i from d2
update d2 set i=6 where concat(s,'z')=5
select id,i from d2
@select mask_full(en,'X') from d1
@select mask_partial(en,'X',0,1) from d1
@select mask_null(en) from d1
@select time(bu),time(bi) from d1
@select time(18446744073709551615)
@select time(9223372036854775807)
@select hour(9223372036854775807)
@select timestamp(0)
@select timestamp(f) from d1
@select unix_timestamp(f) from d1
@select cast(tm as datetime) = cast('2000-01-01' as datetime) from d1
@select time(cast(tm as datetime)),time(cast(tm as datetime(1))) from d1
@select time(cast(cast('12:34:56.789' as time(3)) as datetime))
@select bi*dd from d1
@select 9223372036854775807*99999999999999999999999999999999999.999999999999999999999999999999
@select dd*dd from d1
@select id,j between s and j from d1
@select id,j between en and j from d1
@select id,j not between j and s from d1
@select id,i between j and i from d1
@select id,s between j and s from d1
@select id,j>=s,j<=j from d1
@select id,j>=en,j<=s from d1
@select date_sub(time'10:11:12.5',interval -1e300 second)
@select date_sub(tm,interval 99999999999999 hour) from d1
@select timestampadd(day,1,date'2000-01-01')
@select timestampadd(day,1,date(dt)) from d1
@select timestampadd(hour,1,date(dt)) from d1
@select date_add(20240229,interval b'101' minute)
@select date_add('2024-02-29',interval b'101' minute)
@select date_add('2024-02-29',interval x'35' minute)
@select subtime('0000-00-00',-1)
@select truncate(bi,99999999999999) from d1
@select truncate(-9223372036854775807,20240229123456)
@select json_valid(en),json_valid('3') from d1
@select regexp_instr(s,'a',5) from d1
@select regexp_instr(s,'a',2,1,3) from d1
@select regexp_instr('','a',5)
@select regexp_like(s,x'ff',null) from d1
@select sum(cast(x'3132ff' as binary))
@select sum(x'3132ff'),avg(x'3132ff'),bit_or(x'3132ff')
