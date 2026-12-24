create table t2(id int primary key, a int, b int, d int, g int as (a+b) virtual, key ig(g))
create table t1(id int primary key, a int, b int, g int as (a+b) virtual, key ig(g))
insert into t2(id,a,b,d) values (1,1,2,1),(2,2,1,2),(3,3,0,2),(4,1,0,5)
insert into t1(id,a,b) values (1,1,2),(2,2,0),(3,1,0)
select /*+ inl_join(t2) */ t1.id,t2.id,t2.a,t2.d,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_hash_join(t2) */ t1.id,t2.id,t2.a,t2.d,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.d from t1 join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.d from t1 join t2 on t1.a=t2.g
begin
insert into t2(id,a,b,d) values (10,1,2,2),(12,1,1,9)
explain format='brief' select /*+ inl_join(t2) */ t1.id,t2.id,t2.a,t2.d,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.a,t2.d,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_hash_join(t2) */ t1.id,t2.id,t2.a,t2.d,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.d from t1 join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.d from t1 join t2 on t1.a=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.a,t2.b,t2.d from t1 join t2 on t1.a=t2.g
select /*+ use_index(t2,ig) */ id,a,d,g from t2 where g=3
select /*+ use_index(t2,ig) */ id,d from t2 where g=3
select * from t2 where id=1
rollback
