create table pt (a int, b int, c int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
insert into pt values (1,1,111),(2,2,222),(11,11,1111)
alter table pt drop column c
create table nt (a int, b int)
insert into nt values (3,3)
alter table pt exchange partition p0 with table nt
select * from nt order by a
alter table nt add column d int default 5
select * from nt order by a
insert into nt values (4,4,4)
select * from nt order by a
admin check table nt
create table pt2 (a int, b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
insert into pt2 values (1,1),(11,11)
create table nt2 (a int, b int, c int)
insert into nt2 values (3,3,333),(4,4,444)
alter table nt2 drop column c
alter table pt2 exchange partition p0 with table nt2
alter table pt2 add column d int default 5
select * from pt2 order by a
create table pt3 (a int, b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
insert into pt3 values (1,1),(11,11)
create table nt3 (a int, b int, c varchar(10))
insert into nt3 values (3,3,'abc'),(4,4,'def')
alter table nt3 drop column c
alter table pt3 exchange partition p0 with table nt3
alter table pt3 add column d int default 5
select * from pt3 order by a
create table pt4 (a int, b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
insert into pt4 values (1,1),(11,11)
create table nt4 (a int, b int, key kx(b))
insert into nt4 values (3,3),(4,4)
alter table nt4 drop index kx
delete from nt4 where a=4
alter table pt4 exchange partition p0 with table nt4
alter table pt4 add index ka(a)
select * from pt4 use index(ka) where a>0 order by a
admin check table pt4
