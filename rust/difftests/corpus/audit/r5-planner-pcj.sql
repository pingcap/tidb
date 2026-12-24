create table t1(id int primary key,a int,b int,key ka(a))
create table t2(id int primary key,a int,b int,c int,key kab(a,b,c))
insert into t1 values(1,1,1),(2,2,2),(3,3,3),(4,1,4)
insert into t2 values(1,1,1,1),(2,1,2,2),(3,2,1,3),(4,2,5,4),(5,3,9,5),(6,3,3,6)
set tidb_enable_prepared_plan_cache=1
set tidb_enable_inl_join_inner_multi_pattern=1
prepare s0 from 'select /*+ INL_JOIN(t2) */ t1.id,t2.id from t1 join t2 on t1.a=t2.a where t2.b>? and t2.b<? order by 1,2'
prepare s1 from 'select /*+ INL_HASH_JOIN(t2) */ t1.id,t2.id from t1 join t2 on t1.a=t2.a where t2.b>? and t2.b<? order by 1,2'
prepare s2 from 'select /*+ INL_MERGE_JOIN(t2) */ t1.id,t2.id from t1 join t2 on t1.a=t2.a where t2.b>? and t2.b<? order by 1,2'
prepare s3 from 'select /*+ INL_JOIN(x) */ t1.id,x.a,x.s from t1 join (select a,sum(c) s from t2 where b>? and b<? group by a) x on t1.a=x.a order by 1,2'
prepare s4 from 'select /*+ INL_JOIN(x) */ t1.id,x.a,x.s from t1 join (select a,c+1 s from t2 where b>? and b<?) x on t1.a=x.a order by 1,2,3'
prepare s5 from 'select /*+ INL_JOIN(x) */ t1.id,x.a,x.b from t1 join (select /*+ stream_agg() */ a,b,count(*) n from t2 where b>? and b<? group by a,b) x on t1.a=x.a order by 1,2,3'
prepare s6 from 'select /*+ INL_JOIN(t2) */ t1.id,t2.id from t1 left join t2 on t1.a=t2.a and t2.b>? and t2.b<? order by 1,2'
prepare s7 from 'select /*+ INL_JOIN(t2@s) */ t1.id from t1 where exists(select /*+ qb_name(s) */ 1 from t2 where t1.a=t2.a and t2.b>? and t2.b<?) order by 1'
set @a=0,@b=3
execute s0 using @a,@b
set @a=2,@b=10
execute s0 using @a,@b
set @a=0,@b=100
execute s0 using @a,@b
set @a=4,@b=6
execute s0 using @a,@b
set @a=0,@b=3
execute s1 using @a,@b
set @a=2,@b=10
execute s1 using @a,@b
set @a=0,@b=100
execute s1 using @a,@b
set @a=4,@b=6
execute s1 using @a,@b
set @a=0,@b=3
execute s2 using @a,@b
set @a=2,@b=10
execute s2 using @a,@b
set @a=0,@b=100
execute s2 using @a,@b
set @a=4,@b=6
execute s2 using @a,@b
set @a=0,@b=3
execute s3 using @a,@b
set @a=2,@b=10
execute s3 using @a,@b
set @a=0,@b=100
execute s3 using @a,@b
set @a=4,@b=6
execute s3 using @a,@b
set @a=0,@b=3
execute s4 using @a,@b
set @a=2,@b=10
execute s4 using @a,@b
set @a=0,@b=100
execute s4 using @a,@b
set @a=4,@b=6
execute s4 using @a,@b
set @a=0,@b=3
execute s5 using @a,@b
set @a=2,@b=10
execute s5 using @a,@b
set @a=0,@b=100
execute s5 using @a,@b
set @a=4,@b=6
execute s5 using @a,@b
set @a=0,@b=3
execute s6 using @a,@b
set @a=2,@b=10
execute s6 using @a,@b
set @a=0,@b=100
execute s6 using @a,@b
set @a=4,@b=6
execute s6 using @a,@b
set @a=0,@b=3
execute s7 using @a,@b
set @a=2,@b=10
execute s7 using @a,@b
set @a=0,@b=100
execute s7 using @a,@b
set @a=4,@b=6
execute s7 using @a,@b
begin
insert into t2 values(10,1,4,10),(11,3,4,11)
set @a=0,@b=3
execute s0 using @a,@b
set @a=2,@b=10
execute s0 using @a,@b
set @a=0,@b=100
execute s0 using @a,@b
set @a=4,@b=6
execute s0 using @a,@b
set @a=0,@b=3
execute s1 using @a,@b
set @a=2,@b=10
execute s1 using @a,@b
set @a=0,@b=100
execute s1 using @a,@b
set @a=4,@b=6
execute s1 using @a,@b
set @a=0,@b=3
execute s2 using @a,@b
set @a=2,@b=10
execute s2 using @a,@b
set @a=0,@b=100
execute s2 using @a,@b
set @a=4,@b=6
execute s2 using @a,@b
set @a=0,@b=3
execute s3 using @a,@b
set @a=2,@b=10
execute s3 using @a,@b
set @a=0,@b=100
execute s3 using @a,@b
set @a=4,@b=6
execute s3 using @a,@b
set @a=0,@b=3
execute s4 using @a,@b
set @a=2,@b=10
execute s4 using @a,@b
set @a=0,@b=100
execute s4 using @a,@b
set @a=4,@b=6
execute s4 using @a,@b
set @a=0,@b=3
execute s5 using @a,@b
set @a=2,@b=10
execute s5 using @a,@b
set @a=0,@b=100
execute s5 using @a,@b
set @a=4,@b=6
execute s5 using @a,@b
set @a=0,@b=3
execute s6 using @a,@b
set @a=2,@b=10
execute s6 using @a,@b
set @a=0,@b=100
execute s6 using @a,@b
set @a=4,@b=6
execute s6 using @a,@b
set @a=0,@b=3
execute s7 using @a,@b
set @a=2,@b=10
execute s7 using @a,@b
set @a=0,@b=100
execute s7 using @a,@b
set @a=4,@b=6
execute s7 using @a,@b
rollback
set @a=0,@b=3
execute s0 using @a,@b
set @a=2,@b=10
execute s0 using @a,@b
set @a=0,@b=100
execute s0 using @a,@b
set @a=4,@b=6
execute s0 using @a,@b
set @a=0,@b=3
execute s1 using @a,@b
set @a=2,@b=10
execute s1 using @a,@b
set @a=0,@b=100
execute s1 using @a,@b
set @a=4,@b=6
execute s1 using @a,@b
set @a=0,@b=3
execute s2 using @a,@b
set @a=2,@b=10
execute s2 using @a,@b
set @a=0,@b=100
execute s2 using @a,@b
set @a=4,@b=6
execute s2 using @a,@b
set @a=0,@b=3
execute s3 using @a,@b
set @a=2,@b=10
execute s3 using @a,@b
set @a=0,@b=100
execute s3 using @a,@b
set @a=4,@b=6
execute s3 using @a,@b
set @a=0,@b=3
execute s4 using @a,@b
set @a=2,@b=10
execute s4 using @a,@b
set @a=0,@b=100
execute s4 using @a,@b
set @a=4,@b=6
execute s4 using @a,@b
set @a=0,@b=3
execute s5 using @a,@b
set @a=2,@b=10
execute s5 using @a,@b
set @a=0,@b=100
execute s5 using @a,@b
set @a=4,@b=6
execute s5 using @a,@b
set @a=0,@b=3
execute s6 using @a,@b
set @a=2,@b=10
execute s6 using @a,@b
set @a=0,@b=100
execute s6 using @a,@b
set @a=4,@b=6
execute s6 using @a,@b
set @a=0,@b=3
execute s7 using @a,@b
set @a=2,@b=10
execute s7 using @a,@b
set @a=0,@b=100
execute s7 using @a,@b
set @a=4,@b=6
execute s7 using @a,@b
