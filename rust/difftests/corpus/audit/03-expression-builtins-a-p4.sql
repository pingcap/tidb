create table e1(id int primary key, u int unique, s varchar(20), v varbinary(20), i int, dd decimal(65,30), en enum('a','3'), dt datetime, da date)
insert into e1 values(1,1,'5x',x'3132ff',1,99999999999999999999999999999999999.999999999999999999999999999999,'3','2024-01-31 10:00:00','2024-01-31'),(2,2,'0x',x'2d37ff',2,1,'a','2024-02-29','2024-02-29'),(3,3,'7',x'39',3,1,'a','2024-02-29','2024-02-29')
update e1 set i=50 where id=1 and s
update e1 set i=60 where u=2 and s=0
update e1 set i=70 where id in (1,2) and s>=0
select id,i from e1
delete from e1 where id=2 and s=0
select id from e1
delete from e1 where u=1 and s
select id from e1
delete from e1 where id=1 and s+1>0
select id from e1
delete from e1 where id>0 and id<3 and s+1>0
select id from e1
insert into e1 select id+10,u+10,s,v,i,dd,en,dt,da from e1 where id=1 and s
select count(*) from e1
explain format='brief' delete from e1 where id=1 and s
update e1 set i=9 where id=1 and 1/0 is null
@select sum(v),avg(v) from e1
@select bit_or(v),bit_and(v),bit_xor(v) from e1
@select std(v),variance(v) from e1
@select sum(s),max(v+0) from e1
@select v+0,v+1,v*2,-v,v=12,v>5,v in (12) from e1
@select sum(distinct v) from e1
@select sum(v) over(order by id) from e1
@select date_add(dt,interval x'35' day),date_add(da,interval x'3130' month),date_sub('2024-01-31',interval 0x3130 day) from e1
@select date_add(dt,interval b'00110101' day) from e1
@select dt + interval x'35' day from e1
@select timestampadd(day,x'35',da) from e1
@select adddate(da,x'35'),subdate(da,x'35') from e1
@select regexp_instr(s,'x',9) from e1
@select regexp_instr(v,'x',9) from e1
@select regexp_substr(s,'x',9) from e1
@select regexp_replace(s,'x','y',9) from e1
@select time(9223372036854775808),time(-9223372036854775807-1),timediff(18446744073709551615,0)
@select cast(v as time) from e1
@select hour(v),time_to_sec(v) from e1
@select mask_full(en),1 from e1
select 1
@select json_valid(en) from e1
@select json_valid(cast(s as char)),json_valid(v) from e1
