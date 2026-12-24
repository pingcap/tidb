create table t(a int, b int, c int, key(c), key(b))
insert into t values (1,1,1),(2,2,1),(3,3,1),(4,4,1),(5,5,1),(6,6,2),(7,7,2),(8,8,3)
select a,(select /*+ stream_agg() */ group_concat(t2.b order by t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
select a,(select t2.b from t t2 where t2.a>=t1.a order by t2.b desc limit 1) x from t t1
select a,(select /*+ limit_to_cop() */ t2.b from t t2 where t2.a>=t1.a order by t2.b*2 limit 1,1) x from t t1
select a,(select b from ((select b from t t2 where t2.a>=t1.a order by b limit 1) union all (select b from t t3 where t3.a>=t1.a order by b limit 1)) z limit 1) x from t t1
select a,(select b from ((select b from t t2 where t2.a>=t1.a) union (select b from t t3 where t3.a>=t1.a)) z order by b limit 1) x from t t1
select a,(select max(k) from (select ntile(3) over (order by t2.b) k from t t2 where t2.a>=t1.a limit 2) y) x from t t1
select a from t t1 where (select b from (select b, rank() over (order by b) r from t t2 where t2.a>=t1.a) q where r=1 limit 1)=t1.b
select a,(select x from (with recursive cte as (select t1.a x union all select x+1 from cte where x<10) select * from cte limit 1) y) x from t t1
