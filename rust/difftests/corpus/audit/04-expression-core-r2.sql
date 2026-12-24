create table s1 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s1 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
prepare st2 from 'select * from s1 where a in (?,?)'
set @a=100, @b=200, @c=1,@d=3
execute st2 using @a,@b
show warnings
execute st2 using @c,@d
show warnings
prepare st3 from 'select * from s1 where a in (?,?) and b > ?'
execute st3 using @a,@b,@c
execute st3 using @c,@d,@c
prepare st4 from 'select * from s1 where a = ? or a = ?'
-- expect-diff: open audit finding
execute st4 using @a,@b
-- expect-diff: open audit finding
execute st4 using @c,@d
prepare st5 from 'update s1 set b = b+100 where a in (?,?)'
execute st5 using @a,@b
execute st5 using @c,@d
select * from s1
explain format='brief' select * from s1 where a in (1,3)
prepare st6 from 'delete from s1 where a in (?,?)'
execute st6 using @a,@b
execute st6 using @c,@d
select * from s1
