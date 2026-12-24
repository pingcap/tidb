create table s(id int, ti time(2), t6 time(6),t0 time, dt datetime, n int)
insert into s values (1,null,null,null,null,null)
select cast(sec_to_time(n) as time(2)),cast(sec_to_time(n) as time),cast(maketime(n,1,1) as time),cast(addtime(ti,1) as time(1)) from s
show warnings
insert into s(ti) select sec_to_time(n) from s
insert into s(ti) values (sec_to_time(null))
insert into s(t6) select sec_to_time(n) from s
show warnings
update s set t6=sec_to_time(n)
update s set t0=sec_to_time(n)
update s set t0=maketime(n,1,1)
update s set dt=sec_to_time(n)
update s set n=sec_to_time(n)
update s set ti=ifnull(sec_to_time(n),null)
update s set ti=t0
update s set ti=sec_to_time(5)
update s set ti=sec_to_time(null)
delete from s where cast(sec_to_time(n) as time)>1
select count(*) from s
