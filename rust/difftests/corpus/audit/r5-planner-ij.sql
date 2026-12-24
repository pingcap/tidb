create table o(id int primary key, c int, d int)
create table t1(id int primary key, a int, b int, key(a))
create table t2(id int primary key, a int, b int, key(a))
insert into o values (1,3,1),(2,5,2),(3,9,3),(4,null,4),(5,0,5)
insert into t1 values (1,1,1),(2,1,2),(3,2,3),(4,3,4),(5,4,0)
insert into t2 values (1,1,1),(2,2,2),(3,2,3),(4,3,4),(5,5,5)
select o.id,(select /*+ inl_join(t2) */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_hash_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_merge_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ hash_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ merge_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
explain format='brief' select o.id,(select /*+ inl_join(t2) no_decorrelate() */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_join(t2) no_decorrelate() */ count(*) from t1 left join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_join(t2) no_decorrelate() */ count(t2.id) from t1 left join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select /*+ inl_hash_join(t2) no_decorrelate() */ count(t2.id) from t1 left join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id from o where exists (select /*+ inl_join(t2) no_decorrelate() */ 1 from t1 join t2 on t1.a=t2.a and t1.b*t2.b=o.c) order by o.id
select o.id from o where not exists (select /*+ inl_join(t2) no_decorrelate() */ 1 from t1 join t2 on t1.a=t2.a and t1.b*t2.b>o.c) order by o.id
select o.id, x.s from o, lateral (select /*+ inl_join(t2) */ sum(t1.b*t2.b) s from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x order by o.id
select o.id, x.s from o, lateral (select /*+ inl_join(t2) */ t1.b*t2.b s from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x order by o.id, s
