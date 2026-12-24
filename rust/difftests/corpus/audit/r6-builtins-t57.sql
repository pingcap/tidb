create table d(id int primary key,a time,s varchar(60),r varchar(60))
insert into d values(1,'10:11:12','3000000000000000:1',null)
select date_add(a,interval s hour_minute) from d
update d set r=date_add(a,interval s hour_minute)
select id,r from d
