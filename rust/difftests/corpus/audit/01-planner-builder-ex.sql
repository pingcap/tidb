create table pt(a int, index(a)) partition by range(a)(partition p0 values less than(100), partition p1 values less than(maxvalue))
create table nt(a int, b int, index(a))
insert into nt values(1,777)
alter table nt drop column b
alter table pt exchange partition p0 with table nt
alter table pt add column c int default 0
select a,c from pt
admin check table pt
create table pt2(a int) partition by range(a)(partition p0 values less than(100), partition p1 values less than(maxvalue))
create table nt2(a int, b int, index ib(b))
insert into nt2 values(1,777)
alter table nt2 drop index ib
alter table nt2 drop column b
alter table pt2 exchange partition p0 with table nt2
alter table pt2 add index ia(a)
admin check table pt2
select a from pt2 use index(ia) where a<50
select hex(a) from pt2
create table h1(a bigint unsigned) partition by hash(a) partitions 4
create table h2(a bigint unsigned)
insert into h2 values(18446744073709551615)
alter table h1 exchange partition p3 with table h2
select a from h1 where a=18446744073709551615
insert into h1 values(18446744073709551615)
select a from h1 partition(p1)
create table h3(a int) partition by hash(a) partitions 3
create table h4(a int)
insert into h4 values(-1)
alter table h3 exchange partition p1 with table h4
select * from h3 where a=-1
select * from h3
