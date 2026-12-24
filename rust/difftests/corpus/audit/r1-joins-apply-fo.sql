set sql_mode=''
create table t1(id int primary key, a int, b int, c varchar(10) collate utf8mb4_general_ci, d int not null, key ia(a), key iab(a,b), key ic(c))
insert into t1 values (0,3,1,'a',2),(1,null,null,'A',1),(2,2,0,'a',2),(3,null,null,'b',2),(4,1,2,null,0),(5,1,2,'',0)
create table t2(id int primary key, a int, b int, c varchar(10) collate utf8mb4_general_ci, d int not null, key ia(a), key iab(a,b), key ic(c))
insert into t2 values (0,0,2,'a',1),(1,3,2,null,0),(2,3,2,'c ',1),(3,3,0,'a',1),(4,null,0,'b',0),(5,0,1,'',2),(6,3,0,'c ',2),(7,1,1,'a',2),(8,0,2,'b',2),(9,1,0,'c ',1),(10,3,1,'c ',1),(11,2,0,'c ',0)
create table t3(id int primary key, a int, b int, c varchar(10) collate utf8mb4_general_ci, d int not null, key ia(a), key iab(a,b), key ic(c))
insert into t3 values (0,2,null,'A',2),(1,3,null,null,1),(2,1,0,'a',0)
set tidb_hash_join_version=legacy
set tidb_opt_enable_hash_join=on
set tidb_enable_null_aware_anti_join=off
set tidb_enable_vectorized_expression=on
set tidb_enable_outer_join_reorder=off
set tidb_enable_parallel_apply=off
set tidb_max_chunk_size=32
set tidb_opt_insubq_to_join_and_agg=off
select /*+ hash_join_build(t2) hash_join(t3) */ t1.id,t2.id,t3.id from t1 left join t2 on t1.a=t2.a and t1.b=t2.d join t3 on t1.a<=>t3.d
select t1.id,t2.id from t1 full outer join t2 on t1.a=t2.a
