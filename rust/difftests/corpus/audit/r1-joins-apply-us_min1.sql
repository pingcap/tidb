create table t2(id int primary key, a int, b int, d decimal(6,2), g int as (a+b) virtual, key ia(a), unique key ud(d,id), key ig(g))
create table t1(id int primary key, a int, b int, g int as (a+b) virtual, key ig(g))
insert into t2(id,a,b,d) values (1,1,2,1),(2,2,1,2),(3,3,0,2),(4,1,0,5)
insert into t1(id,a,b) values (1,1,2),(2,2,0),(3,1,0)
begin
insert into t2(id,a,b,d) values (10,1,2,2),(11,5,5,2),(12,1,1,9)
explain format='brief' select id,a,b,d,g from t2 where a=1 or d=2
select id,a,b,d,g from t2 where a=1 or d=2
select /*+ use_index_merge(t2,ia,ud) */ id,a,b,d,g from t2 where a=1 or d=2
select /*+ use_index_merge(t2,ia,ud) */ count(*),sum(a),sum(g) from t2 where a=1 or d=2
select /*+ use_index_merge(t2,ia,ud) */ id,g from t2 where a=1 or d=2
select /*+ use_index_merge(t2,ia,ud) */ id,a,d from t2 where a=1 or d=2
select /*+ inl_join(t2) */ t1.id,t2.id,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_hash_join(t2) */ t1.id,t2.id,t2.g from t1 left join t2 on t1.g=t2.g
select /*+ inl_join(t2) */ t1.id,t2.id,t2.g from t1 join t2 on t1.g=t2.g
explain format='brief' select /*+ inl_join(t2) */ t1.id,t2.id,t2.g from t1 left join t2 on t1.g=t2.g
select t1.id,(select sum(t2.g) from t2 where t2.a=t1.a and (t2.a=1 or t2.d=2)) from t1
rollback
begin
update t2 set a=3 where id=1
select /*+ use_index_merge(t2,ia,ud) */ id,a,b,d,g from t2 where a=1 or d=2
select /*+ use_index_merge(t2,ia,ud) */ count(*),sum(a),sum(g) from t2 where a=1 or d=2
rollback
