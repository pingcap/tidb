create table t(a int, b int, c varchar(20), d decimal(10,2), key(a))
create table s(a int, b int not null, x int primary key, y int unique, key(b))
insert into t values(1,1,'a',1.5),(1,2,'b',2.5),(2,null,'c',null),(null,3,null,4),(3,3,'3',3)
insert into s values(1,1,1,1),(1,2,2,2),(null,3,3,null),(3,3,4,4)
select a, b from t group by a
select a+1, max(b) from t group by a+1
select a+2, max(b) from t group by a+1
select a+1+1, max(b) from t group by a+1
select b from s group by x
select b from s group by y
select b from s where y is not null group by y
select t.b, s.b from t join s on t.a=s.x group by t.a
select s.b from t join s on t.a=s.x group by t.a
select s.b from t left join s on t.a=s.x group by t.a
select s.b from t left join s on t.a=s.x and t.b=1 group by t.a
select a from t having b>1
select a from t having a>1
select a as b from t having b>1
select a as b from t group by b having b>1
select a as b, b as a from t group by a, b having b>1
select max(a) as m from t having m>1
select max(a) as m from t where m>1
select a, count(*) from t order by a
select count(*) from t order by a
-- expect-diff: open audit finding
select max(b) from t group by a order by b
select max(b) from t group by a order by max(c)
select a from t order by max(b)
select a from t group by a order by max(b), a
select distinct a from t order by b
select distinct a from t order by a+1
select distinct a+1 from t order by a+1
select distinct a+1 as x from t order by x+1
select distinct a from t order by max(b)
select distinct a, b from t group by a,b order by max(c)
select a from t group by 1
select a from t group by 2
select max(a) from t group by 1
select a, max(b) from t group by 1 order by 2
select a from t order by 2
select a from t order by 0
select * from t group by 1,2,3,4
select * from t group by a
select *, a from t
-- expect-diff: open audit finding
select a, * from t
select t.*, s.* from t, s where t.a=s.x order by 1,2
select x.* from t
select a from t, s
select t.a from t as q
-- expect-diff: open audit finding
select test.t.a from t
select a a, a a from t order by a
select a a, b a from t order by a
select a a, b a from t group by a
select a as x, b as x from t having x>1
select a as a, b as a from t having a>1
select * from (select a, b as a from t) q
select * from (select a, b from t)
select * from t join t
select * from t join t as T
select * from t q join s q
select 1 as a from t group by a
select 1 as a, a from t order by a
select a from t where max(a)>1
select sum(max(a)) from t
select sum(a) over (order by b) from t where sum(a) over () > 1
select a, any_value(b) from t group by a
select a, b from t where b=1 group by a
select a, b from t where b=a group by a
select a, b from t where b=a+1 group by a
select a, b+1 from t group by a, b+1
select a, b+1+a from t group by a, b+1
select if(a>1,b,1) from t group by a
select a, (select b from s where s.x=t.a) from t group by a
select a, (select b from s where s.x=t.b) from t group by a
select a, (select max(t.b) from s) from t group by a
select a, (select max(t.b+s.b) from s) from t group by a
select (select count(t.a) from s limit 1) from t
select (select count(t.a) from s limit 1) from t group by b
select 1 from t having (select count(t.a))>1
select a from t group by a having (select max(t.b) from s limit 1)>1
select a from t order by (select max(t.b) from s limit 1)
select a, grouping(a) from t group by a with rollup
select a, grouping(b) from t group by a with rollup
select a, b, grouping(a,b), sum(d) from t group by a,b with rollup
select a+1, b, grouping(a+1), sum(d) from t group by a+1,b with rollup
select a, grouping(a) from t group by a
select a, sum(b) from t group by a with rollup having a is null
select a, sum(b) s from t group by a with rollup order by grouping(a), a
select a+1, sum(b) from t group by a with rollup
select b, sum(a) from t group by a with rollup
select distinct a, sum(b) from t group by a with rollup
select a, sum(distinct b), count(distinct b,c) from t group by a with rollup
select a,a,sum(b) from t group by a, a with rollup
