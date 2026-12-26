create temporary table l(id int primary key, b int, key(b))
insert into l values(1,1)
create table n(id int primary key)
select sleep(0.5)
set @s=now(3)
set tidb_snapshot=@s
select * from l
select * from l where id=1
select * from l where id in (1,2)
select b from l use index(b)
explain select * from l
select @@tidb_snapshot
update l set b=2
