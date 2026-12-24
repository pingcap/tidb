create table s(id int, ti time(2), v varchar(20))
insert into s(id,v) values (1,sec_to_time(null))
insert into s(id,ti) values (1,maketime(null,1,1))
insert into s(id,ti) values (1,timediff(null,'1:1:1'))
insert into s(id,ti) values (1,addtime(null,'1:1:1'))
insert into s(id,ti) values (1,cast(null as time))
insert into s(id,ti) values (1,time(null))
insert into s(id,ti) values (sec_to_time(null),null)
insert into s(id) values (hour(sec_to_time(null)))
insert into s(id) values (sec_to_time(null) is null)
set @x=sec_to_time(null)
set sql_mode=''
insert into s(id,ti) values (1,sec_to_time(null))
show warnings
select * from s
