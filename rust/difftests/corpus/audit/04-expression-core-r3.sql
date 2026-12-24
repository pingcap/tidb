create table s1 (id int primary key, a int, b int, unique key uk((tidb_shard(a)), a))
insert into s1 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
prepare st from 'explain format=''brief'' select * from s1 where a in (?,?)'
set @a=100, @b=200, @c=1,@d=3
execute st using @a,@b
prepare st from 'explain format=''brief'' select * from s1 where a = ?'
execute st using @a
prepare st from 'explain format=''brief'' select * from s1 where a = ? or a = ?'
execute st using @a,@b
create table t2 (id int primary key, a int, b int, unique key uk(a))
insert into t2 values (1,1,1),(2,2,2),(3,3,3),(4,100,4),(5,200,5)
prepare st7 from 'select * from t2 where a in (?,?)'
execute st7 using @a,@b
execute st7 using @c,@d
prepare st8 from 'select * from t2 where (a = 100 and a = ?) or (a = ? and a = 200)'
execute st8 using @a,@b
execute st8 using @c,@d
