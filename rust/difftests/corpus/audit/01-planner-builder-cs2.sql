create table a3(b int, c int, unique key(c))
insert into a3 values (1,1),(2,2),(3,3),(0,0)
create table n3(b int, c int)
insert into n3 values (1,1),(2,2),(3,3),(0,0)
prepare s from "select c from a3 where c in (?,?,?) order by c"
set @p0=1.0,@p1='a',@p2=2.0
execute s using @p0,@p1,@p2
select c from a3 where c in (1.0,'a',2.0) order by c
prepare s from "select c from n3 where c in (?,?,?) order by c"
execute s using @p0,@p1,@p2
select c from n3 where c in (1.0,'a',2.0) order by c
prepare s from "select c from n3 where c in (?,?) order by c"
set @p0=1.0,@p1='a'
execute s using @p0,@p1
select c from n3 where c in (1.0,'a') order by c
set @p0=1,@p1='a'
execute s using @p0,@p1
set @p0=1.0,@p1='2'
execute s using @p0,@p1
set @p0=1e0,@p1='a'
execute s using @p0,@p1
set @p0=date'2020-01-01',@p1='a'
execute s using @p0,@p1
set @p0='1',@p1='a'
execute s using @p0,@p1
prepare s from "select c in (?,?), c=?, c>? , c in (?,?) from n3 order by c"
set @p0=1.0,@p1='a'
execute s using @p0,@p1,@p1,@p1,@p1,@p0
prepare s from "select 'a' in (?,?), 0 in (?,?), ? in (0,1.0), ? = 0, ?=?"
execute s using @p0,@p1,@p0,@p1,@p1,@p1,@p0,@p1
select 'a' in (1.0,'a'), 0 in (1.0,'a'), 'a' in (0,1.0), 'a' = 0, 1.0='a'
