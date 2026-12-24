create table t(id int primary key,a int,b int,c int,key iab(a,b))
insert into t values(1,1,10,0),(2,1,20,0),(3,2,5,0),(4,2,15,0),(5,3,1,0),(6,3,12,0)
prepare s from 'select b from t where a = ? or a = ? order by b limit 2'
set @x=1
set @y=3
set @z=2
execute s using @x,@y
execute s using @x,@y
execute s using @x,@z
