create table d(id int primary key,m int,x double,a datetime(3),r varchar(60),t time)
insert into d values(1,null,2.5,'2024-01-01 10:11:12.345',null,null),(2,5,1e20,'2024-01-01 10:11:12.345',null,null)
update d set r=sec_to_time(m)
select id,r from d
update d set t=sec_to_time(m)
select id,t from d
update d set r=maketime(1,1,x)
select id,r from d
update d set t=maketime(1,m,1)
select id,t from d
insert into d(id,r) values(3,sec_to_time(null))
insert into d(id,r) values(4,maketime(1,2,null))
insert into d(id,r) values(5,maketime(1,70,3))
insert into d(id,t) select 10+id,sec_to_time(m) from d where id<3
select id,r,t from d order by id
delete from d where sec_to_time(m) is null
delete from d where maketime(1,1,x) is null
select id from d order by id
