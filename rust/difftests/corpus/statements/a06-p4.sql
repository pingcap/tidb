create table pk(id int primary key, u int, v int, unique(u))
insert into pk values(1,1,1),(2,2,2),(3,3,3)
set @x=1,@y=2,@n=null
prepare s from 'select * from pk where u in (?,?)'
execute s using @x,@y
execute s using @x,@x
execute s using @x,@y
select @@last_plan_from_cache
prepare s from 'select * from pk where id in (?,?)'
execute s using @x,@x
execute s using @x,@y
select @@last_plan_from_cache
create table ck(a int, b int, c int, primary key(a,b) clustered)
insert into ck values(1,1,1),(2,2,2)
prepare s from 'select * from ck where (a,b) in ((?,?),(?,?))'
execute s using @x,@x,@y,@y
execute s using @x,@x,@x,@x
execute s using @x,@x,@y,@y
select @@last_plan_from_cache
create table hp(id int primary key, v int) partition by hash(id) partitions 4
insert into hp values(1,1),(2,2)
prepare s from 'select * from hp where id in (?,?)'
execute s using @x,@y
execute s using @x,@x
execute s using @x,@y
select @@last_plan_from_cache
create table rp(id int primary key, v int) partition by range(id) (partition p0 values less than (3))
insert into rp values(1,1),(2,2)
prepare s from 'select * from rp where id in (?,?)'
set @z=5
execute s using @x,@y
execute s using @x,@z
execute s using @x,@y
select @@last_plan_from_cache
prepare s from 'select * from pk where id in (1,1,?)'
execute s using @x
execute s using @y
execute s using @y
select @@last_plan_from_cache
prepare s from 'select id,v from pk where id in (?,?)'
execute s using @x,@n
execute s using @x,@y
execute s using @x,@y
select @@last_plan_from_cache
create table sv(s varchar(10) primary key clustered, v int)
insert into sv values('a',1),('b',2)
set @a='a',@b='b'
prepare s from 'select * from sv where s in (?,?)'
execute s using @a,@b
execute s using @a,@a
execute s using @a,@b
select @@last_plan_from_cache
