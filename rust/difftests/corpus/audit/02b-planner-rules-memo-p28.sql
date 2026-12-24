create table i(id int primary key, v int, u int unsigned, y year, ti tinyint, key(v))
create table s(k varchar(20), n int, key(k))
insert into i values(1,1,1,2001,1),(2,2,2,2002,2),(3,null,null,null,null),(0,0,0,0,0),(127,127,127,2020,127)
insert into s values('1',1),('1.0',2),('01',3),('1.5',4),('2abc',5),('abc',6),(null,7),('',8),('300',9),('127',10),('128',11),(' 2',12),('2e0',13),('2147483648',14),('-1',15),('127.0',16),('0x1',17),('99999999999999999999',18)
select i.id,s.n from i join s on i.id=s.k order by 1,2
select i.id,s.n from i join s on i.ti=s.k order by 1,2
select i.id,s.n from i join s on i.y=s.k order by 1,2
select i.id,s.n from i join s on i.u=s.k order by 1,2
select i.id,s.n from i left join s on i.id=s.k order by 1,2
select i.id,s.n from i right join s on i.id=s.k order by 1,2
select i.id,s.n from i right join s on i.ti=s.k order by 1,2
select id from i where ti in (select k from s) order by 1
select id from i where ti not in (select k from s where k is not null) order by 1
select id from i where not exists (select 1 from s where s.k=i.ti) order by 1
select n from s where k in (select ti from i) order by 1
select n from s where not exists (select 1 from i where s.k=i.ti) order by 1
select n from s where k not in (select ti from i where ti is not null) order by 1
select id, ti in (select k from s) from i order by 1
select n, k in (select ti from i) from s order by 1
select i.id,s.n from i join s on i.id=s.k and i.ti=s.k order by 1,2
select i.id,s.n from i join s on i.id=s.k and i.v=s.n order by 1,2
select i.id,s.n from i join s on i.id=s.k+0 order by 1,2
select i.id,s.n from i join s on cast(i.id as double)=cast(s.k as double) order by 1,2
select /*+ inl_join(i) */ i.id,s.n from i join s on i.id=s.k order by 1,2
select /*+ inl_join(i) */ i.id,s.n from s left join i on i.id=s.k order by 1,2
select /*+ merge_join(i,s) */ i.id,s.n from i join s on i.ti=s.k order by 1,2
select count(*) from i join s on i.id=s.k join s s2 on i.id=s2.k
select i.id, x.c from i join (select k, count(*) c from s group by k) x on i.id=x.k order by 1,2
-- expect-diff: open audit finding
show warnings
insert into i(id) select s.k from s join i on i.id=s.k where s.n=1 on duplicate key update v=9
update i join s on i.id=s.k set i.v=s.n where s.n in (1,4,5)
-- expect-diff: open audit finding
select * from i order by 1
delete i from i join s on i.id=s.k where s.n=5
-- expect-diff: open audit finding
select * from i order by 1
