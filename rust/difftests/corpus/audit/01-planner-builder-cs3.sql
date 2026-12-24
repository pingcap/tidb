create table n3(c int, s varchar(5), d decimal(5,1), r double, t datetime, b bigint unsigned)
insert into n3 values (0,'0',0,0,'2020-01-01',0),(1,'1',1,1,'2020-01-02',1),(2,'2',2,2,'2020-01-03',2),(3,'3',3,3,'2020-01-04',3)
prepare s from "select c from n3 where c in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
set @p0='a',@p1=1
execute s using @p0,@p1
set @p0='a',@p1='1'
execute s using @p0,@p1
set @p0='a',@p1=1e0
execute s using @p0,@p1
set @p0='a',@p1='2x'
execute s using @p0,@p1
set @p0='1x',@p1='2'
execute s using @p0,@p1
set @p0='1x',@p1=2.0
execute s using @p0,@p1
set @p0=1.0,@p1=2.0
execute s using @p0,@p1
set @p0=null,@p1=2.0
execute s using @p0,@p1
set @p0='99999999999999999999',@p1=2.0
execute s using @p0,@p1
prepare s from "select c from n3 where r in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
set @p0='1x',@p1='2'
execute s using @p0,@p1
prepare s from "select c from n3 where d in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
set @p0='1x',@p1='2'
execute s using @p0,@p1
prepare s from "select c from n3 where b in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
set @p0='1x',@p1='2'
execute s using @p0,@p1
set @p0=-1,@p1='2'
execute s using @p0,@p1
prepare s from "select c from n3 where t in (?,?) order by c"
set @p0='a',@p1='2020-01-02'
execute s using @p0,@p1
set @p0='a',@p1=20200103
execute s using @p0,@p1
prepare s from "select c from n3 where c=? or c=? order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
prepare s from "select c from n3 where c not in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
prepare s from "select c from n3 where s in (?,?) order by c"
set @p0='a',@p1=1.0
execute s using @p0,@p1
set @p0=0,@p1=1.0
execute s using @p0,@p1
set @x='a',@y=1.0
select c from n3 where c in (@x,@y) order by c
select c from n3 where c in ('a',@y) order by c
select c from n3 where c in (concat('a',''),@y) order by c
select c from n3 where c in (concat('a',s),s) order by c
select c from n3 where c in (concat('a',s),d) order by c
prepare s from "delete from n3 where c in (?,?)"
set sql_mode=''
execute s using @x,@y
select c from n3
