create table t1(a int, b int, c int, primary key(a))
create table t2(a int, b int, d int, key(a))
insert into t1 values(1,1,1),(2,2,2),(3,null,3),(4,4,null)
insert into t2 values(1,1,10),(2,5,20),(5,2,50),(null,4,40),(1,3,11)
select * from t1, lateral (select max(d) m from t2 where t2.a=t1.a) x order by 1
select * from t1 join lateral (select max(d) m from t2 where t2.a=t1.a) x on true order by 1
select * from t1 cross join lateral (select count(*) m from t2 where t2.a=t1.a) x order by 1
select * from t1, lateral (select count(*) m from t2 where t2.a=t1.a) x order by 1
select * from t1 left join lateral (select count(*) m from t2 where t2.a=t1.a) x on true order by 1
select * from t1 join lateral (select count(*) m from t2 where t2.a=t1.a) x on x.m=0 order by 1
select * from t1 left join lateral (select count(*) m from t2 where t2.a=t1.a) x on x.m=0 order by 1
select * from t1, lateral (select sum(d) m from t2 where t2.a=t1.a) x where x.m is null order by 1
select * from t1, lateral (select count(*) m, max(d) n, 5 k from t2 where t2.a=t1.a) x order by 1
select * from t1, lateral (select count(*)+1 m from t2 where t2.a=t1.a) x order by 1
select * from t1, lateral (select count(*) m from t2 where t2.a=t1.a having m=0) x order by 1
select * from t1, lateral (select max(d) m from t2 where t2.a>t1.a) x order by 1
select * from t1, lateral (select max(d) m from t2 where t2.a=t1.a and t2.b>1) x order by 1
select * from t1, lateral (select max(d) m from t2 where t2.a=t1.a group by t2.a) x order by 1
select * from t1, lateral (select * from (select max(d) m from t2 where t2.a=t1.a) y) x order by 1
select * from t1 x1, lateral (select max(d) m from t2 where t2.a=x1.a) x, lateral (select count(*) n from t2 where t2.d=x.m) y order by 1
select /*+ no_decorrelate() */ * from t1, lateral (select /*+ no_decorrelate() */ max(d) m from t2 where t2.a=t1.a) x order by 1
select * from t1, lateral (select max(d) m from t2) x order by 1
explain format='plan_tree' select * from t1, lateral (select max(d) m from t2 where t2.a=t1.a) x
explain format='plan_tree' select * from t1, lateral (select count(*) m from t2 where t2.a=t1.a) x
select * from t1, lateral (select d from t2 where t2.a=t1.a limit 1) x order by 1,4
select * from t1, lateral (select d from t2 where t2.a=t1.a order by d desc limit 1) x order by 1,4
select * from t1, lateral (select distinct t2.a from t2 where t2.a=t1.a) x order by 1,4
select * from t1, lateral (select row_number() over (order by d) r,d from t2 where t2.a=t1.a) x order by 1,4
select a,(select max(d) from t2 where t2.a=t1.a) m from t1 order by 1
select a,(select count(*) from t2 where t2.a=t1.a) m from t1 order by 1
select a from t1 where (select count(*) from t2 where t2.a=t1.a)=0 order by a
select a from t1 where (select max(d) from t2 where t2.a=t1.a) is null order by a
