create table a4(a varchar(6), b tinyint, c year, e smallint, primary key(b) nonclustered, unique key(c))
create table i4(a varchar(6), b tinyint primary key, c int, e smallint, unique key(c))
insert into a4 values ('ab',1,2020,1),('cd',2,1999,2),(null,3,0,3)
insert into i4 values ('ab',1,1,1),('cd',2,2,2),(null,3,3,3)
explain update a4 set e=18446744073709551615 where c in (0,'1')
explain update a4 set e=18446744073709551615 where c in (0,1)
explain update a4 set e=18446744073709551615 where c in ('0','1')
explain update a4 set e=18446744073709551615 where c=0
explain update a4 set e=18446744073709551615 where c='0'
explain update i4 set e=18446744073709551615 where c in (0,'1')
explain update i4 set e=18446744073709551615 where c in (0,1)
explain select * from a4 where c in (0,'1')
explain select * from a4 where c in (0,1)
explain select * from i4 where c in (0,'1')
explain select * from i4 where b in (0,'1')
explain delete from a4 where c in (0,'1')
update i4 set e=18446744073709551615 where c in (3,'1')
update i4 set e=18446744073709551615 where c in (2,1)
update i4 set e=18446744073709551615 where c=3
update i4 set e=18446744073709551615 where c>2
update i4 set e=18446744073709551615
select * from i4
