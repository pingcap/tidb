create table t14(id int primary key, u int, b int, unique(u))
insert into t14 values(1,1,1),(2,2,2)
prepare s from 'select * from t14 where id=?'
set @a='1x',@b='2y',@c=1
execute s using @a
execute s using @a
execute s using @a
execute s using @c
execute s using @a
prepare s2 from 'select * from t14 where u=?'
execute s2 using @a
execute s2 using @a
execute s2 using @a
prepare s3 from 'select * from t14 where id in (?,?)'
execute s3 using @a,@b
execute s3 using @a,@b
execute s3 using @a,@b
prepare s4 from 'select * from t14 where u in (?,?)'
execute s4 using @a,@b
execute s4 using @a,@b
prepare s5 from 'update t14 set b=b+1 where id=?'
execute s5 using @c
execute s5 using @c
execute s5 using @a
prepare s6 from 'select * from t14 where id=? and b=1'
execute s6 using @a
execute s6 using @a
prepare s7 from 'select * from t14 where b=?'
execute s7 using @a
execute s7 using @a
select * from t14 where id='1x'
select * from t14 where id='1x'
select * from t14 where u='1x'
select * from t14 where id in ('1x','2y')
select * from t14 where id in ('1x','2y')
delete from t14 where id='1x'
create table pk(id int primary key)
insert into pk values(1),(2)
prepare s from 'select * from pk where id in (?,?)'
set @x=1,@y=2
execute s using @x,@y
execute s using @x,@y
select @@last_plan_from_cache
execute s using @x,@x
select @@last_plan_from_cache
execute s using @x,@y
select @@last_plan_from_cache
execute s using @x,@x
execute s using @x,@x
select @@last_plan_from_cache
execute s using @x,@y
select @@last_plan_from_cache
create table tp(a int)
prepare s2 from 'alter table tp comment="x"'
execute s2
execute s2
prepare s3 from 'create table tp2(a int)'
execute s3
prepare s4 from 'show tables'
execute s4
prepare s5 from 'select * from nope'
prepare s6 from 'admin show ddl jobs'
prepare s7 from 'analyze table tp'
execute s7
prepare s8 from 'explain select 1'
execute s8
prepare s9 from 'begin'
execute s9
prepare s9 from 'commit'
execute s9
prepare s10 from 'do 1'
execute s10
prepare s11 from 'set @q=1'
execute s11
insert into pk values(100),(101)
begin
rollback
insert into pk values(200),(201)
begin pessimistic
commit
insert into pk values(300),(301)
start transaction
rollback
