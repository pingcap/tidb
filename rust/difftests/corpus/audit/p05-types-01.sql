select date_add('2020-10-10 10:11', interval 1 day), date_add('2020-10-10 10:11', interval 1 hour)
select date_add('2020-10-10 24:00:00', interval 1 day)
create table s(id int primary key,v varchar(50),r varchar(50))
insert into s values(1,'2020-10-10 10:11',null)
update s set r=date_add(v,interval 1 day)
select r from s
