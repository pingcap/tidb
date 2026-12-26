create table t1(a int,b int)
create table t2(a int,b int)
create table t3(a int,b int)
insert into t1 values(1,1),(2,2),(null,3),(5,5)
insert into t2 values(1,10),(1,11),(2,20)
insert into t3 values(1,1),(2,20),(3,3)
select t1.b from t1 left join t2 using(a) order by t2.a, t1.b
select t1.b from t1 left join t2 using(a) order by t2.a, t1.b limit 2
select t1.b,row_number() over(order by t2.a,t1.b) r from t1 left join t2 using(a) order by r
select t1.b,sum(t1.b) over(partition by t2.a) r from t1 left join t2 using(a) order by 1,2
select t2.b from t2 right join t1 using(a) order by t2.a,t1.b
select t2.b from t2 right join t1 using(a) order by t1.a,t1.b
select t1.b, t2.a from t1 join t2 using(a) where exists(select 1 from t3 where t3.a >= t1.b) order by 1,2
select t1.b, t2.a from t1 left join t2 using(a) where exists(select 1 from t3 where t3.a >= t1.b) order by 1,2
select t1.b, t2.a from t1 left join t2 using(a) where t1.b not in (select b from t3) order by 1,2
select t1.b, t2.a from t1 left join t2 using(a) where (select max(b) from t3 where t3.a>=t1.b)>1 order by 1,2
select t2.* from t1 left join t2 using(a) where (select max(b) from t3 where t3.a>=t1.b)>1 order by 1,2
select t1.b, t2.a from t1 left join t2 using(a) where exists(select 1 from t3 where t3.a >= t1.b) and t2.a > 0 order by 1,2
select a from t1 join t2 using(a) where t2.a = (select max(a) from t3 where t3.a=t2.a) order by 1
select a from t1 join t2 using(a) where t2.a+0 = (select max(a) from t3 where t3.a=t1.a) order by 1
select a from t1 join t2 using(a) where case when t2.a=1 then (select max(a) from t3 where t3.a=t1.a) else 1 end order by 1
select a from t1 join t2 using(a) group by b
select a from t1 join t2 using(a) group by t1.b, b
select max(t1.a) from t1 join t2 using(a) group by b
select t1.b,b from t1 join t2 on t1.a=t2.a group by b
select distinct t1.a from t1 left join t2 using(a) order by t2.a
select distinct t1.a from t1 join t2 using(a) order by t2.a
create table f1(a int, b int)
create table f2(a bigint, b int)
insert into f1 values(1,1),(2,2)
insert into f2 values(1,1),(2,2)
select f1.b from f1 join f2 using(a) order by f2.a
explain format='brief' select f1.b from f1 join f2 using(a) order by f2.a
create table p(a varchar(10) collate utf8mb4_unicode_ci)
create table q(a varchar(10) collate utf8mb4_0900_ai_ci)
select * from p join q using(a)
select * from p natural join q
select * from p except select * from q
select * from p intersect select * from q
select * from p union select * from q
select * from p join q on p.a=q.a
select * from p where a in (select a from q)
select * from p left join q using(a)
drop table p
create table p(id int primary key,a int,c int,key(c))
insert into p values (1,1,1),(2,2,1),(3,3,3),(4,4,null)
with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.a = (select max(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id <=> (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
set tidb_opt_cartesian_join_order_threshold=100
create table h1(a int,b int)
create table h2(a int,b int)
create table h3(a int,b int)
insert into h1 values(1,1),(2,2)
insert into h2 values(1,1),(2,2)
insert into h3 values(1,1),(2,2)
explain format='brief' select 1 from h2 x1, h3 x2, h1 x4 where x1.a=x4.a
set tidb_opt_cartesian_join_order_threshold=0
explain format='brief' select 1 from h2 x1, h3 x2, h1 x4 where x1.a=x4.a
explain format='brief' select /*+ set_var(tidb_opt_cartesian_join_order_threshold=100) */ 1 from h2 x1, h3 x2, h1 x4 where x1.a=x4.a
set tidb_opt_cartesian_join_order_threshold=1
set tidb_opt_join_reorder_threshold=5
select 1 from h2 x1 join h3 x2 left join h1 x4 on x4.a=x1.a and x4.b=x2.b
explain format='brief' select 1 from h2 x1 join h3 x2 left join h1 x4 on x4.a=x1.a and x4.b=x2.b
explain format='brief' select 1 from h2 x1, h3 x2, h1 x4 where x1.a=x4.a
set tidb_opt_join_reorder_threshold=0
set tidb_opt_cartesian_join_order_threshold=0
create table g1(a int,b int)
insert into g1 values(1,1)
set tidb_enable_new_only_full_group_by_check=1
select a from g1 group by a having max(b)>0 order by b
select a from g1 group by a order by b
select a from g1 group by a having max(b)>0 order by a+b
select a,a+1 from g1 group by a having b>0
select x.a from (select a,b,a c,b d from g1) x group by x.c,x.c+x.c,x.a having max(x.d)>0 order by x.b
set tidb_enable_new_only_full_group_by_check=0
create table m1(a bigint primary key,b int)
insert into m1 values(1,1)
select tidb_encode_record_key(database(),'m1','1x') is null
select right(tidb_encode_record_key(database(),'m1',1.5),16)
select right(tidb_encode_record_key(database(),'m1',18446744073709551615),16)
create view v1 as select * from m1
select tidb_encode_record_key(database(),'v1',1) is null
create temporary table tt(a int primary key,b int)
select tidb_encode_record_key(database(),'tt',1) is null
create table cc(a varchar(3),b decimal(5,2),primary key(a,b) clustered,key kb(b))
select right(tidb_encode_record_key(database(),'cc','abcdef','1.23x'),40)
select right(tidb_encode_index_key(database(),'m1','a','3x'),10)
create table ii(a int primary key,b int,key kb(b))
select right(tidb_encode_index_key(database(),'ii','kb','3x','4y'),20)
select right(tidb_encode_index_key(database(),'cc','kb','3x','abcdef','1.2x'),20)
select json_extract(tidb_decode_key(tidb_encode_record_key(database(),'cc','A','1.23')),'$.handle')
select tidb_decode_key('74800000000000005c5f7280000000000000')
explain format='brief' select * from information_schema.statements_summary_history where summary_end_time > '2024-01-01 00:00:00'
explain format='brief' select * from information_schema.statements_summary_history where summary_begin_time < '2024-01-01 00:00:00'
explain format='brief' select * from information_schema.slow_query where time > '2024-01-01 00:00:00'
explain format='brief' select * from information_schema.slow_query where time < '2024-01-01 00:00:00'
