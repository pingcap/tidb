create table f(a int, b int, c varchar(10), primary key(a,c) clustered) partition by hash(a) partitions 3
insert into f values(1,2,'x')
-- expect-diff: open audit finding
explain select b from f where a=1 and c='x'
-- expect-diff: open audit finding
explain select * from f where a=1 and c='x'
-- expect-diff: open audit finding
select tidb_row_checksum() from f where a=1 and c='x'
create table f1(a int primary key, b int) partition by hash(a) partitions 3
insert into f1 values(1,2)
create table f2(a int, b int, c varchar(10), unique key(a,c)) partition by hash(a) partitions 3
insert into f2 values(1,2,'x')
-- expect-diff: open audit finding
select tidb_row_checksum() from f2 where a=1 and c='x'
-- expect-diff: open audit finding
explain select b from f2 where a=1 and c='x'
create table f3(a int, b int, c varchar(10), primary key(a,c) clustered)
insert into f3 values(1,2,'x')
create table f4(a int, c varchar(10), b int, primary key(a) nonclustered) partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)
insert into f4 values(1,'x',3),(11,'x',3)
-- expect-diff: open audit finding
select tidb_row_checksum() from f4 where a=1
-- expect-diff: open audit finding
select tidb_row_checksum() from f4 where a=11
create table f5(a varchar(10), b int, primary key(a) clustered) partition by key(a) partitions 3
insert into f5 values('x',3)
-- expect-diff: open audit finding
select tidb_row_checksum() from f5 where a='x'
-- expect-diff: open audit finding
explain select b from f5 where a='x'
