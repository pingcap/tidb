create table d1(`x.a` int, a int) partition by hash(a) partitions 4
insert into d1 values(1,2),(2,1),(3,3),(1,0),(5,5)
select * from d1 where `x.a`=1 order by a
select * from d1 where a=1
select * from d1 where a=2 and `x.a`=1
create table d2(`x.a` int, a int) partition by range(a) (partition p0 values less than (2), partition p1 values less than (4), partition p2 values less than maxvalue)
insert into d2 values(1,2),(2,1),(3,3),(1,0),(5,5)
select * from d2 where `x.a`=1 order by a
select * from d2 where a=1
create table d3(`x.a` int, a int) partition by list columns(a) (partition p0 values in (0,1), partition p1 values in (2,3), partition p2 values in (5))
insert into d3 values(1,2),(2,1),(3,3),(1,0),(5,5)
select * from d3 where `x.a`=1 order by a
select * from d3 where a=1
create table d4(`a` int, `x.a` int) partition by hash(`x.a`) partitions 4
insert into d4 values(1,2),(2,1),(3,3),(1,0),(5,5)
select * from d4 where `x.a`=1 order by a
select * from d4 where a=1 order by 2
set tidb_partition_prune_mode='static'
select * from d1 where `x.a`=1 order by a
select * from d2 where `x.a`=1 order by a
select * from d3 where `x.a`=1 order by a
delete from d1 where `x.a`=1
select * from d1 order by a
update d2 set `x.a`=9 where `x.a`=1
select * from d2 order by a
