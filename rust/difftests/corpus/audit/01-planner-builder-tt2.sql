create table t(a int primary key,b int)
insert into t values(1,1),(2,2),(3,3)
prepare d from 'delete from t where a>?'
prepare u from 'update t set b=b+? where a=?'
prepare u2 from 'update t set b=b+? where a>?'
prepare i from 'insert into t values(?,?)'
prepare r from 'replace into t values(?,?)'
prepare pd from 'delete from t where a=?'
set @a=0,@b=1,@c=56
create temporary table t(a int primary key,b int)
insert into t values(1,100),(2,200)
execute u using @b,@b
select row_count()
execute u2 using @b,@a
select row_count()
execute i using @c,@c
select row_count()
execute r using @b,@b
select row_count()
select * from t
execute pd using @b
select row_count()
execute d using @b
select row_count()
select * from t
drop temporary table t
select * from t
begin
create temporary table t(a int primary key,b int)
insert into t values(1,100),(2,200)
execute u using @b,@b
execute u2 using @b,@a
select * from t
rollback
select * from t
drop temporary table t
select * from t
execute u using @b,@b
execute u2 using @b,@a
select * from t
create temporary table t(a int primary key,b int)
insert into t values(1,100),(2,200)
execute u using @b,@b
execute u2 using @b,@a
execute d using @b
select * from t
drop temporary table t
select * from t
create global temporary table g(a int primary key,b int) on commit delete rows
create table g2(a int primary key,b int)
insert into g2 values(1,1)
prepare g from 'select * from g2 where a>?'
execute g using @a
execute g using @a
create temporary table g2 like g2
execute g using @a
select * from g2
truncate table g2
execute g using @a
alter table g2 add column z int
drop table g2
execute g using @a
