create table t1(id int primary key,a int,b int,c varchar(6) collate utf8mb4_general_ci,d decimal(6,2),u bigint unsigned,s varchar(6),dt date,f double,e enum('x','y','1'),key ka(a),key kbc(b,c),key kd(d),key ku(u),key ks(s))
insert into t1 values (1,0,null,'A',null,3,'2','2024-01-01',-0.0,'1'),(2,0,null,'b ',null,3,'b ','2024-02-01',null,'1'),(3,1,1,'b',null,2,null,null,null,null),(4,2,1,'b ',null,18446744073709551615,'a','2024-01-01',-0.0,'x'),(5,1,1,'1',1,3,'A',null,-0.0,null),(6,0,2,null,1.00,18446744073709551615,'b ','2024-02-01',1,'y'),(7,1,3,'',3,3,'b',null,-0.0,'x'),(8,4,3,'b ',1,2,'b','2024-02-01',2.5,null),(9,2,null,'',1,18446744073709551615,'2','2024-01-01',2.5,'1'),(10,4,null,'b ',null,2,'1','2024-02-01',0,'1'),(11,4,1,'a',3,1,null,null,0,'x'),(12,2,2,'',3,2,'b ','2024-01-01',0,null),(13,2,1,'b',3,1,'b ',null,-0.0,'y'),(14,3,1,'b',2.5,3,'2','2024-01-01',-0.0,'y'),(15,null,2,'b ',3,null,'2',null,1,'x'),(16,null,2,null,null,null,'2',null,-0.0,null),(17,1,1,'A',null,18446744073709551615,'a','2024-01-01',2.5,null),(18,0,1,'A',3,1,'1','2024-01-01',2.5,'1'),(19,4,2,'b ',2.5,null,null,'2024-01-01',-0.0,'y'),(20,2,1,'A',null,2,'1','2024-02-01',1,'1'),(21,null,1,null,2.5,1,null,'2024-02-01',1,'1'),(22,4,3,'b',1,18446744073709551615,'b ',null,0,null),(23,2,2,'1',2.5,null,'1','2024-01-01',1,'x'),(24,null,2,null,null,2,'A','2024-02-01',1,'1'),(25,3,2,'a',null,18446744073709551615,'2',null,0,'x')
create table t2(id int primary key,a int,b int,c varchar(6) collate utf8mb4_general_ci,d decimal(6,2),u bigint unsigned,s varchar(6),dt date,f double,e enum('x','y','1'),key ka(a),key kbc(b,c),key kd(d),key ku(u),key ks(s))
insert into t2 values (1,3,3,'a',3,18446744073709551615,null,'2024-01-01',1,'y'),(2,null,1,'b',2.5,18446744073709551615,'a','2024-01-01',null,'1'),(3,1,3,null,1.00,18446744073709551615,'2','2024-01-01',2.5,null),(4,0,1,'',1.00,18446744073709551615,'2',null,2.5,'1'),(5,0,2,'1',null,3,'b','2024-01-01',0,'1'),(6,3,1,null,null,null,'a',null,1,'x'),(7,1,2,'b',3,2,'A','2024-01-01',2.5,null),(8,1,1,'',3,3,'a','2024-02-01',0,null),(9,1,null,'b ',null,3,'2',null,1,'y'),(10,null,3,null,3,18446744073709551615,'a','2024-02-01',null,'y'),(11,1,2,'b',3,null,'b ','2024-01-01',null,null),(12,1,null,'b',null,null,'b ',null,null,'x'),(13,0,3,'a',null,3,'a','2024-02-01',1,'x'),(14,4,null,'b ',2.5,18446744073709551615,'2','2024-01-01',0,'y'),(15,4,3,'A',null,1,'1','2024-01-01',null,null),(16,null,2,'1',3,2,'b ','2024-01-01',2.5,'1'),(17,null,null,'A',3,3,null,'2024-01-01',1,'1'),(18,4,2,'A',1,18446744073709551615,'a','2024-01-01',1,'x'),(19,1,null,'',1.00,null,'2','2024-01-01',null,'y'),(20,0,3,'A',null,2,'a','2024-01-01',0,'y')
create table t3(id int primary key,a int,b int,c varchar(6) collate utf8mb4_general_ci,d decimal(6,2),u bigint unsigned,s varchar(6),dt date,f double,e enum('x','y','1'),key ka(a),key kbc(b,c),key kd(d),key ku(u),key ks(s))
insert into t3 values (1,0,2,null,3,18446744073709551615,'b','2024-02-01',null,'x'),(2,0,null,'',1,3,null,'2024-01-01',0,null),(3,4,null,null,null,2,'2','2024-01-01',-0.0,'1'),(4,0,null,'b',1.00,null,'b','2024-02-01',1,'x'),(5,0,1,'',1.00,2,null,'2024-02-01',0,'y'),(6,0,1,'a',3,null,'2','2024-01-01',0,'x'),(7,0,2,'b ',3,1,null,'2024-02-01',1,'y'),(8,null,3,'',2.5,18446744073709551615,'A','2024-02-01',-0.0,'1')
create table e0 like t1
analyze table t1,t2,t3,e0
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_opt_insubq_to_join_and_agg=0
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_executor_concurrency=5
set @@session.tidb_index_join_batch_size=25000
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_index_join_batch_size=1
set @@session.tidb_index_join_batch_size=25000
set @@session.tidb_opt_insubq_to_join_and_agg=1
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_enable_null_aware_anti_join=0
set @@session.tidb_enable_parallel_apply=1
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_enable_null_aware_anti_join=1
set @@session.tidb_opt_enable_semi_join_rewrite=0
set @@session.tidb_index_join_batch_size=1
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_hash_join_version=legacy
set @@session.tidb_enable_null_aware_anti_join=1
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_index_join_batch_size=3
set @@session.tidb_opt_insubq_to_join_and_agg=1
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_max_chunk_size=1024
set @@session.tidb_enable_null_aware_anti_join=0
set @@session.tidb_executor_concurrency=5
set @@session.tidb_executor_concurrency=5
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_index_join_batch_size=3
set @@session.tidb_max_chunk_size=32
set @@session.tidb_enable_parallel_apply=0
set @@session.tidb_opt_enable_semi_join_rewrite=1
set @@session.tidb_hash_join_version=legacy
select /*+ hash_join_build(x) */ x.id from t2 x where x.s in (select  y.c from t2 y)
-- expect-diff: open audit finding
explain select /*+ hash_join_build(x) */ x.id from t2 x where x.s in (select  y.c from t2 y)
