create table s(id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s values (1,1,1),(3,3,3),(4,100,4),(5,200,5)
prepare p from 'select id from s where a in (?,?) and b>0'
set @a=100,@b=200
execute p using @a,@b
set @a=1,@b=3
execute p using @a,@b
prepare p from 'select id from s where a in (?,3)'
execute p using @a
set @a=100
execute p using @a
prepare p from 'select t1.id,s.id from s t1 join s on t1.id=s.id where s.a in (?,?)'
set @a=1,@b=3
execute p using @a,@b
set @a=100,@b=200
execute p using @a,@b
prepare p from 'select id from s where (a=? and b=1) or (a=? and b=4)'
set @a=1,@b=100
-- expect-diff: open audit finding
execute p using @a,@b
set @a=100,@b=1
-- expect-diff: open audit finding
execute p using @a,@b
set tidb_enable_non_prepared_plan_cache=1
select id from s where a in (1,3)
select id from s where a in (100,200)
select id from s where a in (1,200)
