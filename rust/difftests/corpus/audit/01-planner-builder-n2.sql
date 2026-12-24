create table t(a int, b int, c varchar(20), d decimal(10,2), key(a))
create table s(a int, b int not null, x int primary key, y int unique, key(b))
create table e(a int, b int)
insert into t values(1,1,'a',1.5),(1,2,'b',2.5),(2,null,'c',null),(null,3,null,4),(3,3,'3',3)
insert into s values(1,1,1,1),(1,2,2,2),(null,3,3,null),(3,3,4,4)
select a in (select a from s), b in (select a from s), a not in (select a from s) from t
select a in (select b from s) from t
select a not in (select b from s) from t
select a not in (select b from e) from t
select a in (select b from e) from t
select null in (select b from e), null not in (select b from e), null in (select b from s), null not in (select b from s)
select (a,b) in (select a,b from s) from t
select (a,b) not in (select a,b from s) from t
select (a,b) = any (select a,b from s) from t
select (a,b) <> all (select a,b from s) from t
select (a,b) <> any (select a,b from s) from t
select (a,b) = all (select a,b from s) from t
select a > all (select a from s) from t
select a >= all (select b from s) from t
select a < any (select a from s) from t
select a > all (select a from e), a < any (select a from e), a = all (select a from e), a <> any (select a from e), a <> all (select a from e), a = any (select a from e) from t
select a = all (select a from s), a <> any (select a from s), a = all (select x from s where x=1), a <> any (select x from s where x=1) from t
select a <=> any (select a from s) from t
select a <=> all (select a from s) from t
select * from t where a > all (select a from s where s.b=t.b)
select * from t where a = all (select a from s where s.b=t.b)
select * from t where a <> any (select a from s where s.b=t.b)
select * from t where a not in (select a from s where s.b=t.b)
select * from t where a in (select a from s where s.b=t.b)
select a, a not in (select a from s where s.b=t.b) from t
select a, a in (select a from s where s.b=t.b) from t
select a, a <> any (select a from s where s.b=t.b) from t
select a, a = all (select a from s where s.b=t.b) from t
select a, a >= all (select a from s where s.b=t.b) from t
select exists(select 1 from s where s.a=t.a), not exists(select 1 from s where s.a=t.a) from t
select exists(select 1 from e), exists(select count(*) from e), exists(select max(a) from s where 1=0), not exists(select 1 from s limit 0)
select exists(select 1 from s where s.a=t.a limit 0) from t
select exists(select 1 from s where s.a=t.a limit 1,1) from t
select exists(select count(*) from s where s.a=t.a) from t
select exists(select count(*) from s where s.a=t.a having count(*)>1) from t
select * from t where (select a from s where s.x=t.a) = 1
select * from t where (select a from s) = 1
select (select a from s) from t
select (select a,b from s limit 1) from t
select (a,b) = (select a,b from s where x=1) from t
select (a,b) > (select a,b from s where x=1) from t
select (a,b) <=> (select a,b from s where x=3) from t
select (a,b) = (select a from s where x=1) from t
select a = (select a,b from s where x=1) from t
select a in (select a,b from s) from t
select (a,b) in (select a from s) from t
select (a,b) > any (select a,b from s) from t
select (a,b) in ((1,1),(2,null)) from t
select (a,b) not in ((1,1),(2,null)) from t
select a in (1,2,null), a not in (1,2,null), a not in (1,2) from t
select a in ((select a from s where x=1), 2) from t
select a in (select a from s union select b from s) from t
select a not in (select a from s union all select b from t) from t
select a from t where a in (select a from s order by b limit 1)
select a from t where a in (select max(a) from s group by b)
select a from t where a not in (select max(a) from s group by b)
select a from t where a in (select max(a) from s where s.b=t.b)
select a, (select count(*) from s where s.a=t.a) from t
select a, (select count(*) from s where s.a>t.a) c from t having c=0
select a, (select sum(b) from s where s.a=t.a) from t
select a, (select count(*)+1 from s where s.a=t.a) from t
select a, (select ifnull(max(b),-1) from s where s.a=t.a) from t
select a, (select count(*) from s where s.a=t.a group by s.a) from t
select a, (select count(*) from s where s.a=t.a having count(*)>0) from t
select a, (select s.b from s where s.a=t.a order by s.b desc limit 1) from t
select a, (select distinct s.b from s where s.a=t.a and s.x<>2) from t
select a, (select t2.b from t t2 where t2.a=t.a and t2.b=(select max(s.b) from s where s.a=t2.a and s.b<=t.b)) from t
select (select a from s where s.x=1 and t.b=1) from t
select (select 1 from s where s.x=1 and t.b=1 for update) from t
select * from t where exists(select 1 from s where s.a=t.a and s.b>t.b)
select * from t where not exists(select 1 from s where s.a=t.a and s.b>t.b)
select * from t where not exists(select 1 from s where s.a=t.a) or b=1
select * from t where a in (select a from s) or b in (select b from s where a is null)
select * from t where (a in (select a from s)) is null
select * from t where (a in (select a from s)) is not true
select * from t where not (a in (select b from s))
select * from t where not (a > any (select b from s))
select * from t where c in (select a from s)
select * from t where a in (select c from t)
select * from t where c not in (select a from s where a is not null)
select * from t where d in (select b+0.5 from s)
select 'a' in (select c from t), 'A' in (select c from t), binary 'A' in (select c from t)
select c = any(select upper(c) from t) from t
select c = any(select upper(c) collate utf8mb4_general_ci from t) from t
select * from t left join s on t.a in (select a from s)
select * from t left join s on t.a=s.a and s.b in (select b from t)
select * from t join s on t.a=s.a and exists(select 1 from t)
select * from t q where a=(select max(a) from t where b=q.b)
select (select max(q.a) from s) from t q
select (select q.a+max(s.a) from s) from t q
select (select sum(q.a) from s where s.x=1) from t q group by q.b
select max(a) from t having max(a) in (select a from s)
select max(a) from t having max(a) > all (select a from s where a is not null and a<3)
select a from t group by a having a in (select b from s where s.a=t.a)
select a, sum(b) from t group by a having sum(b) > (select avg(s.b) from s where s.a=t.a)
select a from t order by (select b from s where s.x=t.a), a
select count(*) from t group by (select b from s where s.x=t.a)
select count(*), (select b from s where s.x=t.a) k from t group by k
select row(1,2) in (select a,b from s), row(1,null) in (select a,b from s), row(9,null) in (select a,b from s), row(null,null) in (select a,b from e)
select a from t where row(a,b) not in (select a,b from s where a is not null)
select (select a from t where a=1 limit 1) + (select b from s where x=2)
select 1 = all(select a from s where a is null), 1 <> all(select a from s where a is null), 1 > any(select a from s where a is null)
select * from t where a > any(select a from s where a is null) is null
