drop table if exists zt
create table zt(a int primary key, b int)
create temporary table zl(a int primary key, b int, key ib(b))
insert into zl values(1,1)
set @ts=(select date_sub(now(6), interval 1 second))
do sleep(1.2)
set tidb_snapshot=now(6)
select * from zl
select * from zl where a=1
select * from zl where a in (1,2)
select b from zl where b=1
select zt.a from zt join zl on zt.a=zl.a
explain format='brief' select * from zl
set tidb_snapshot=''
