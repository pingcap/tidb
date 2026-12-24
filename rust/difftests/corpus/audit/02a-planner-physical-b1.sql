create table t(id int primary key, a int, b int, c int, key iab(a,b))
insert into t values (1,1,10,0),(2,1,20,0),(3,2,5,0),(4,2,15,0),(5,3,1,0),(6,3,12,0),(7,null,3,0),(8,null,13,0)
prepare s from 'select /*+ use_index(t,iab) */ b from t where a = ? or a = ? order by b limit 5'
set @x=1,@y=3
execute s using @x,@y
execute s using @x,@y
set @x=1,@y=2
execute s using @x,@y
prepare s2 from 'select /*+ use_index(t,iab) */ a,b,c from t where a in (?,?) order by b'
set @x=1,@y=3
execute s2 using @x,@y
set @x=1,@y=2
execute s2 using @x,@y
set @x=null,@y=2
execute s2 using @x,@y
create table u(id int primary key, a int, b int, c int, key iab(a,b), key icb(c,b))
insert into u select * from t
update u set c=a+2
prepare s3 from 'select /*+ use_index_merge(u,iab,icb) */ b from u where (a = ? or a = ?) or (c=?) order by b limit 4'
set @x=1,@y=3,@z=4
execute s3 using @x,@y,@z
set @x=1,@y=2
execute s3 using @x,@y,@z
create table p(a int, b int, c int, key iab(a,b)) partition by hash(c) partitions 3
insert into p values (1,10,0),(1,20,1),(2,5,2),(2,15,3),(3,1,4),(3,12,5)
analyze table p
prepare s4 from 'select /*+ use_index(p,iab) */ b from p where a = ? or a = ? order by b limit 5'
set @x=1,@y=3
execute s4 using @x,@y
set @x=1,@y=2
execute s4 using @x,@y
