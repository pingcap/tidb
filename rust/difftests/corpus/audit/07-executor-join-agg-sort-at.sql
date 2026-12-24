create table s(id int, ti time(2), t0 time)
insert into s values (1,null,null),(2,'-10:00:00.5','1:0:0'),(3,'9:00',null)
select addtime(ti,1),subtime(ti,1),addtime(ti,'1'),addtime(ti,t0) from s
update s set ti=addtime(ti,1) where id=1
update s set ti=addtime(ti,1) where id=2
update s set ti=addtime(ti,1)
update s set ti=addtime(ti,'1')
update s set ti=subtime(ti,1)
update s set ti=addtime(ti,t0)
show warnings
insert into s select 5,addtime(ti,1),null from s
select * from s
