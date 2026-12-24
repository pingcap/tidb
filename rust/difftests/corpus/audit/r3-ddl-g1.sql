create table u4(a int primary key nonclustered, b int) partition by hash(b) partitions 2 update indexes (`primary` global)
insert into u4 values(1,1)
insert into u4 values(1,2)
select * from u4 order by b
create table u6(a int primary key nonclustered, b int, c int, unique key uc(c)) partition by hash(b) partitions 2 update indexes (`primary` global, uc global)
show create table u6
insert into u6 values(1,1,1)
insert into u6 values(1,2,2)
insert into u6 values(2,2,1)
create table u7(a int primary key nonclustered global, b int, c int, unique key uc(c) global) partition by hash(b) partitions 2
show create table u7
create table u8(a int, b int, c int, primary key (a) nonclustered, unique key uc(c)) partition by hash(b) partitions 2 update indexes (`PRIMARY` global, uc global)
show create table u8
create table u9(a int, b int, c int, primary key (a) nonclustered)
insert into u9 values(1,1,1),(2,2,2)
alter table u9 partition by hash(b) partitions 2 update indexes (`primary` global)
show create table u9
insert into u9 values(1,2,2)
admin check table u9
admin check table u4
