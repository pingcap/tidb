create table s1 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s1 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
set @a=100
set @b=200
set @c=1
set @d=3
prepare st from 'select id from s1 where a in (?,?)'
execute st using @a,@b
execute st using @c,@d
prepare dt from 'delete from s1 where a in (?,?)'
execute dt using @a,@b
execute dt using @c,@d
select id from s1
