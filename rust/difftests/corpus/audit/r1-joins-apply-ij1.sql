create table t1(id int primary key, a int, b int, key ia(a))
create table t2(id int primary key, x int, y int)
create table o(k int, v int)
insert into t1 values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)
insert into t2 values (1,1,1),(2,2,2),(3,3,3),(4,4,4)
insert into o values (1,1),(2,2),(3,3),(9,9)
with c as (select x from t2) select /*+ inl_join(q) */ o.k, q.x from o join (select /*+ hash_join(t1, c) */ t1.a, c.x from t1 join c on t1.b=c.x) q on o.k=q.a join c c2 on c2.x=q.x
-- expect-diff: open audit finding
explain format='brief' with recursive c as (select 1 n union all select /*+ inl_join(t1) */ t1.a+1 from c join t1 on c.n=t1.a where c.n<4) select * from c
with recursive c as (select 1 n union all select /*+ inl_join(t1) */ t1.a+1 from c join t1 on c.n=t1.a where c.n<4) select * from c
-- expect-diff: open audit finding
explain format='brief' with recursive c as (select 1 n union all select /*+ inl_join(t1) hash_join(c) leading(o, (t1,c)) */ o.k+1 from o join (t1 join c on t1.b=c.n) on o.k=t1.a where c.n<4) select * from c
with recursive c as (select 1 n union all select /*+ inl_join(t1) hash_join(c) leading(o, (t1,c)) */ o.k+1 from o join (t1 join c on t1.b=c.n) on o.k=t1.a where c.n<4) select * from c
