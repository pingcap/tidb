create table pt(a int primary key, b int) partition by hash(a) partitions 4
create table nt(a int primary key, b int)
insert into pt values(1,1),(2,2),(3,3),(4,4)
insert into nt values(5,55),(6,66),(2,22)
alter table pt exchange partition p1 with table nt without validation
set tidb_partition_prune_mode='static'
explain format='brief' select * from pt where a in (2,5,6)
select * from pt where a in (2,5,6)
-- expect-diff: open audit finding
select * from pt partition(p1) where a in (2,5,6)
set tidb_partition_prune_mode='dynamic'
explain format='brief' select * from pt where a in (2,5,6)
select * from pt where a in (2,5,6)
select * from pt partition(p1) where a in (2,5,6)
select * from pt partition(p1) where a in (2,6)
select * from pt partition(p1) where a = 6
create table h(a int primary key, b int) partition by hash(a) partitions 4
insert into h values(1,1),(2,2),(3,3),(4,4),(5,5)
prepare s from 'select * from h where a in (?,?,?)'
set @a=1,@b=2,@c=3
execute s using @a,@b,@c
execute s using @a,@b,@c
set @c=2
execute s using @a,@b,@c
set @c=5
execute s using @a,@b,@c
set @a=5
execute s using @a,@b,@c
create table h2(a int primary key, b int)
insert into h2 values(1,1),(2,2),(3,3),(4,4),(5,5)
prepare s from 'select * from h2 where a in (?,?,?)'
execute s using @a,@b,@c
execute s using @a,@b,@c
set @a=1
execute s using @a,@b,@c
execute s using @a,@b,@c
set @c=2
execute s using @a,@b,@c
