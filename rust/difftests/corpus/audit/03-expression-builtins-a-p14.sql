create table e1(id int primary key, v varbinary(20), y year, en enum('5','10'), dt datetime, f float, s varchar(20), j json, bt bit(10), d decimal(20,4))
insert into e1 values(1,x'3132ff',0,'10','2024-01-31 10:00:00',0.1,'',null,2,20240131),(2,x'2d37ff',2024,'5','2024-01-31 10:00:00',2.55,'a','1',3,0),(3,x'39',1901,'5',null,-1.005,'1','{}',1,1.5)
@select sum(v),avg(v) from (select v from e1 limit 10) x
@select bit_or(v) from (select v from e1 limit 10) x
@select id from (select id,v from e1 limit 10) x where v order by id
@select id from (select id,v from e1 limit 10) x where concat(v) order by id
@select id from (select id,v from e1 limit 10) x where v or 0 order by id
@select id from e1 where v order by id
-- expect-diff: open audit finding
select id from e1 where concat(v) order by id
explain format='brief' select id from e1 where concat(v)
@select id from e1 where v+0 order by id
@select id from (select id,y from e1 limit 10) x where not date(y) order by id
@select id,date(y),not date(y),date(y)>0,date(y) is null,date(0),not date(0) from e1
@select id from e1 where not date(y) order by id
explain format='brief' select id from e1 where not date(y)
@select id,round(f,2),round(f),round(f,1),truncate(f,1) from e1
select f,round(f,2),round(f,10) from e1 where id=1
set tidb_enable_vectorized_expression=0
@select id,round(f,2),round(f,10),truncate(f,1) from e1
set tidb_enable_vectorized_expression=1
update e1 set s=round(f,1)
select id,s from e1
update e1 set s=concat(f)
select id,s from e1
update e1 set s=f
select id,s from e1
update e1 set s=abs(f)
select id,s from e1
update e1 set s=round(f)
select id,s from e1
update e1 set s=ceil(f)+f
select id,s from e1
update e1 set s=date_add(dt,interval en day_hour)
select id,s from e1
update e1 set s=date_add(dt,interval en minute_second)
update e1 set s=date_add(dt,interval bt day_hour)
select id,s from e1
update e1 set s=date_add(dt,interval j hour_second) where id=2
select id,s from e1
select date_add('2024-01-01',interval x'35' day_hour),date_add('2024-01-01',interval b'00110101' hour_minute)
@select id from e1 where date_add(dt,interval en day_hour)>'2024-01-01' order by id
@select id,json_type(s) from e1
@select json_type(s) from (select s from e1 limit 3) x
insert into e1(id,s) select id+10,json_type(s) from e1
update e1 set s=json_type(s)
@select mask_full(en) from (select en from e1 limit 1) x
