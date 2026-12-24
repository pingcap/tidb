create table t(a int primary key,b int)
insert into t values(1,1),(2,2)
prepare s from 'select * from t where a>? order by a'
prepare p from 'select * from t where a=?'
prepare i from 'insert into t values(?,?)'
prepare u from 'update t set b=b+? where a=?'
prepare d from 'delete from t where a>?'
set @a=0,@b=1
execute s using @a
execute p using @b
create temporary table t(a int primary key,b int)
insert into t values(55,1)
select * from t
execute s using @a
execute s using @a
execute p using @b
set @c=56
execute i using @c,@c
execute u using @b,@c
select * from t
execute d using @a
select * from t
prepare s2 from 'select * from t where a>? order by a'
execute s2 using @a
drop table t
select * from t
execute s using @a
execute s2 using @a
execute p using @b
create temporary table t(x varchar(10),y int)
insert into t values('q',1)
-- expect-diff: open audit finding
execute s using @a
execute p using @b
execute i using @c,@c
drop temporary table t
execute s using @a
execute p using @b
create table k(a int primary key,b int)
insert into k values(1,1)
select * from k where a=1
set tidb_enable_non_prepared_plan_cache=1
select * from k where a>0
select * from k where a>0
create temporary table k(a int primary key,b int)
select * from k where a>0
select * from k where a=1
drop table k
select * from k where a>0
