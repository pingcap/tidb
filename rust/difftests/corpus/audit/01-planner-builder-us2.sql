create table t1(a int, b int)
create table t2(a int, b int)
create table t3(a int, b int, d int, key(a))
insert into t1 values(1,1),(2,2),(3,null),(null,4)
insert into t2 values(1,1),(2,3),(4,4),(null,1)
insert into t3 values(1,1,1),(2,2,2),(4,3,3),(3,1,5)
-- expect-diff: open audit finding
select a from t1 join t2 using(a) where exists(select 1 from t3 where t3.a=t2.a) order by 1
-- expect-diff: open audit finding
select a from t1 join t2 using(a) where t2.a in (select a from t3) order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where t2.a in (select a from t3) order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where t2.a not in (select a from t3) order by 1
select a from t1 left join t2 using(a) where t2.a=(select 1) order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where t2.a=(select max(a) from t3 where t3.b=t1.b) order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where (select max(a) from t3 where t3.b=t1.b)=t2.a order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where exists(select 1 from t3 where t3.a=t1.a) and t2.a>0 order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) where t2.a>0 and exists(select 1 from t3 where t3.a=t1.a) order by 1
select a from t1 left join t2 using(a) where t1.b in (select b from t3) and t2.a is null order by 1
select a,t2.a from t1 left join t2 using(a) where t1.b in (select b from t3) order by 1
select a,t2.a,(select 1) from t1 left join t2 using(a) where exists (select 1) order by 1
-- expect-diff: open audit finding
select a,t2.a,(select max(d) from t3 where t3.a=t1.a) from t1 left join t2 using(a) order by 1
-- expect-diff: open audit finding
select a,(select max(d) from t3 where t3.a=t1.a),t2.a from t1 left join t2 using(a) order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) group by a having max(t2.a)>0 order by 1
-- expect-diff: open audit finding
select a from t1 join t2 using(a) group by a having max(t2.a)>0 order by 1
-- expect-diff: open audit finding
select a,max(t2.a) m from t1 left join t2 using(a) group by a having m>0 order by 1
-- expect-diff: open audit finding
select a,max(t2.a) from t1 left join t2 using(a) group by a order by max(t2.a)
-- expect-diff: open audit finding
select row_number() over (order by t2.a) from t1 join t2 using(a) order by 1
-- expect-diff: open audit finding
select row_number() over (order by t2.a) from t1 left join t2 using(a) order by 1
-- expect-diff: open audit finding
select a, rank() over (partition by t2.a order by t1.b) from t1 left join t2 using(a) order by 1,2
select a from t1 left join t2 using(a) order by (select t2.a),1
select a from t1 left join t2 using(a) order by exists(select 1 from t3 where t3.a=t2.a),1
-- expect-diff: open audit finding
select t2.a+0, sum(t2.a) from t1 left join t2 using(a) group by t2.a+0 order by 1
delete t1 from t1 left join t2 using(a) where t1.b in (select 99) and t2.a is null
update t1 left join t2 using(a) set t1.b=t2.a where exists(select 1 from t3 where t3.a=t2.a)
select * from t1 order by 1,2
select t1.a,l.x from t1 join t2 using(a), lateral (select t1.b+1 x) l order by 1
select t1.a,l.x from t1 join t2 using(a), lateral (select t2.a+1 x) l order by 1
select t1.a,l.x from t1 left join t2 using(a) left join lateral (select t2.a+1 x) l on true order by 1
select t1.b,l.x from t1 left join t2 using(a) left join lateral (select t2.a+1 x) l on true order by 1
