create table s(id int primary key, v varchar(50), r varchar(50))
insert into s(id,v) values(1,'2020-10-10 10:11'),(2,'2020-10-10 24:00:00'),(3,'99-12-31 1:1:1'),(4,'2020-10-10  10:11:12'),(5,'20201010101112.5'),(6,'20101'),(7,'2020-10-10 10:11:12-13:14'),(9,'2020-10-10 10:11:12 a')
update s set r=date_add(v, interval 1 day)
select * from s
update s set r=date_add(v, interval 1 hour) where id<>2
select * from s
insert into s(id,v) values(20,date_add('2020-10-10 1:1',interval 1 month))
insert into s(id,v) select id+100,date_add(v,interval 1 month) from s where id in (1,3,4)
select * from s where id>=20
insert into s(id,v) values(1,'x') on duplicate key update r=date_sub(s.v, interval 1 day)
select * from s where id=1
select id from s where date_add('2020-10-09 24:00:00',interval id day) is null
select id, date_add(20201010101112.5, interval id day) from s where id<3
select date_add(20201010101112.5, interval 1 day), date_add(201010.5, interval 1 day), date_add(2020101010.5, interval 1 day)
set tidb_enable_vectorized_expression=0
select v, date_add(v, interval 1 day) from s where id<20
