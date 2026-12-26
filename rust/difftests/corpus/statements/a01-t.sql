create table tm(t time primary key, k int, u time)
insert into tm values('10:00:00',1,'10:00:00')
select * from tm where t=4294967295
select * from tm where u=4294967295
select * from tm where t in (4294967295,1)
select * from tm where t=8385960
select * from tm where t=99999999
select * from tm where t=9999999999
select * from tm where t=-4294967295
select * from tm where t='4294967295'
select * from tm where t=4294967295.5
select cast(4294967295 as time)
insert into tm values(4294967295,1,1)
insert ignore into tm values(4294967295,1,1)
explain select * from tm where t=4294967295
explain select * from tm where t in (4294967295,1)
explain update tm set k=1 where t=4294967295
explain select * from tm where t=8385960
