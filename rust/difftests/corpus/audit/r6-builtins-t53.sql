create table d(id int primary key,a datetime,s varchar(60),r varchar(60))
insert into d values(1,'2024-01-01 10:11:12','99999999999999999999:1',null)
select id,date_add(a,interval s hour_minute) from d
select date_add('2024-01-01',interval '99999999999999999999:1' hour_minute)
