create table m(id int primary key,a int,d datetime, dt date, s varchar(20))
insert into m values(1,1,'2020-01-01','2020-01-01','2020-01-01'),(2,2,'2020-01-01','2020-01-01','x'),(3,3,'2021-01-01','2020-01-01','a')
explain select id from m where d between date'2020-01-01' and 20200101
explain select id from m where d between date'2020-01-01' and 20200101 and d=date'2020-01-01'
explain select id from m where d<20200101.0 and d=date'2020-01-01'
explain select id from m where d>=cast(20200101 as double) and d=date'2020-01-01'
select id from m where d<=20200101 and d>=date'2020-01-01' and d='2020-01-01'
select id from m where cast(d as double)<=20200101 and d=date'2020-01-01'
select id from m where cast(d as double)<=20200101
select id from m where cast(d as double)<=20200101 and d='2020-01-01'
select id from m where d+0<=20200101 and d='2020-01-01'
select id from m where d+0<=20200101 and d=date'2020-01-01'
select id from m where cast(d as signed)<=20200101 and d=date'2020-01-01'
select id from m where cast(d as decimal(20,3))<=20200101 and d=date'2020-01-01'
select id from m where hex(d)=hex('2020-01-01 00:00:00') and d=date'2020-01-01'
select id from m where cast(d as char)='2020-01-01 00:00:00' and d=date'2020-01-01'
select id from m where length(d)=19 and d=date'2020-01-01'
select id from m where s=d and d=date'2020-01-01'
select id from m where concat(d)='2020-01-01 00:00:00' and d=date'2020-01-01'
select id from m where a*1e0<1.5 and a='1'
select id from m where s=dt and dt=timestamp'2020-01-01 00:00:00'
