create table d(id int primary key,a datetime,s varchar(60),r varchar(60))
insert into d values(1,'2024-01-01 10:11:12','1:9999999999999999999',null)
update d set r=date_add(a,interval s second_microsecond) where id=1
select id,r from d
