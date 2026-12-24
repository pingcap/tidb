create table a3(a varchar(6), b int, c int, primary key(a,b) clustered, unique key(c))
insert into a3 values ('a',1,1),('a',2,2),('b',1,null),('',0,3),('a ',5,4)
prepare s from "select count(*) from a3 where a3.c in (?,?,?,?)"
set @p0=1.0,@p1='a',@p2=10,@p3=2.0
execute s using @p0,@p1,@p2,@p3
execute s using @p0,@p1,@p2,@p3
select count(*) from a3 where a3.c in (1.0,'a',10,2.0)
prepare s2 from "select c from a3 where a3.c in (?,?)"
set @p0=1.0,@p1=2.0
execute s2 using @p0,@p1
execute s2 using @p0,@p1
set @p0=1,@p1=2
execute s2 using @p0,@p1
set @p0=1.0,@p1=2.0
execute s2 using @p0,@p1
set @p0='1',@p1='2'
execute s2 using @p0,@p1
set @p0=1.0,@p1='2'
execute s2 using @p0,@p1
set @p0='a',@p1=2.0
execute s2 using @p0,@p1
set @p0='a',@p1=1
execute s2 using @p0,@p1
set @p0=1.0,@p1='a'
execute s2 using @p0,@p1
prepare s3 from "select c from a3 where a3.c in (?,?,?)"
set @p0=1.0,@p1='a',@p2=2
execute s3 using @p0,@p1,@p2
set @p2=2.0
execute s3 using @p0,@p1,@p2
