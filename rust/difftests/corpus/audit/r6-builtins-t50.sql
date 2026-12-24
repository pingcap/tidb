set time_zone='America/New_York'
create table d(id int primary key,c timestamp(6) null,s varchar(60),y timestamp(6) null)
insert into d values(0,'2024-03-10 01:30:00',null,null),(1,'2024-01-10 01:30:00',null,null)
select id,addtime(c,'01:00:00') from d where id=0
select id,subtime(c,'-01:00:00') from d where id=0
select id,addtime(c,time'01:00:00') from d where id=0
update d set s=addtime(c,'01:00:00')
select * from d order by id
update d set y=addtime(c,time'01:00:00')
select * from d order by id
insert into d select id+10,c,addtime(c,'01:00:00'),null from d
insert into d(id,s) values(20,addtime(timestamp'2024-03-10 01:30:00','01:00:00'))
update d set s=subtime(c,'-01:00:00') where id=0
delete from d where addtime(c,'01:00:00')='2024-03-10 02:30:00'
select * from d order by id
set sql_mode=''
update d set s=null
update d set s=addtime(c,'01:00:00')
select * from d order by id
insert into d values(30,'2038-01-18 22:14:07',null,null)
select id,addtime(c,'01:00:00') from d where id=30
update d set s=addtime(c,'01:00:00') where id=30
select * from d where id=30
insert into d values(31,'1970-01-01 00:00:01',null,null)
select id,subtime(c,'10:00:00') from d where id=31
update d set s=subtime(c,'10:00:00') where id=31
select * from d where id=31
select id,timestampadd(hour,1,c) from d where id=0
update d set s=timestampadd(hour,1,c) where id=0
select s from d where id=0
