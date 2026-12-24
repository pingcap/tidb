create table s1 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s1 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
set @a=100
set @b=200
set @c=1
set @d=3
prepare st from 'update s1 set b=b+100 where a in (?,?)'
execute st using @a,@b
execute st using @c,@d
select id,a,b from s1
create table s2 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s2 values (1,1,1),(2,2,2),(3,3,3)
insert into s2 values (4,100,4),(5,200,5)
prepare d2 from 'delete from s2 where a in (?,?)'
execute d2 using @a,@b
execute d2 using @c,@d
select id from s2
