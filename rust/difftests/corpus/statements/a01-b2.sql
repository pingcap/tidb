create table a5(b int primary key, e smallint)
insert into a5 values(1,1),(2,2),(-1,1)
update a5 set e=18446744073709551615 where b=(1)
update a5 set e=18446744073709551615 where (b)=1
update a5 set e=18446744073709551615 where (b=1)
update a5 set e=18446744073709551615 where b=-1
update a5 set e=18446744073709551615 where b=1+0
update a5 set e=18446744073709551615 where b in ((1))
update a5 set e=18446744073709551615 where b in (((1)))
update a5 set e=18446744073709551615 where b in (-1)
update a5 set e=18446744073709551615 where b in (1+0,2)
update a5 set e=18446744073709551615 where (b) in (1,2)
update a5 set e=18446744073709551615 where (b in (1,2))
update a5 set e=18446744073709551615 where ((b)) in (1,2)
update a5 set e=18446744073709551615 where b=true
update a5 set e=18446744073709551615 where b=x'01'
update a5 set e=18446744073709551615 where b='1'
update a5 set e=18446744073709551615 where b=_utf8mb4'1'
update a5 set e=18446744073709551615 where b=1.0
explain update a5 set e=1 where b=-1
explain update a5 set e=1 where b=(1)
create table t16(a int primary key, b varchar(9), c datetime unique)
insert into t16 values(2,'2','2020-01-01')
select a from t16 where a=('5x' div 2)
select a from t16 where a=-('5x' div 2)
select a from t16 where a in (('5x' div 2),3)
select a from t16 where a=truncate(1.5,'1x')
select a from t16 where c=timestamp'2020-01-01 00:00:00'
explain select a from t16 where c=timestamp'2020-01-01 00:00:00'
explain select * from t16 where a=2+0
explain select * from t16 where a in (2+0,3)
delete from t16 where a=('5x' div 2)
create table pt(a int primary key, b int) partition by hash(a) partitions 4
insert into pt values(1,1),(2,2)
explain select * from pt where a=1+0
explain select * from pt where a in (1+0,2)
explain select * from pt where a=-1
select * from pt where a in (1+0,2)
