create table a4(a varchar(6), b tinyint, c year, e smallint, primary key(b) nonclustered, unique key(c))
insert into a4 values ('ab',1,2020,1),('cd',2,1999,2),(null,3,0,3)
update a4 set e=18446744073709551615 where c='0'
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
update a4 set e=18446744073709551615 where c in (0,1)
-- expect-diff: open audit finding
select * from a4
update a4 set e=18446744073709551615 where c in ('0',1)
update a4 set e=18446744073709551615 where c in (2020,1999)
update a4 set e=18446744073709551615 where b in ('1',2)
update a4 set e=18446744073709551615 where b=1 or b=2
update a4 set e=18446744073709551615 where b=1 and c=2020
update a4 set e=18446744073709551615 where c=2020 and a='ab'
update a4 set e=18446744073709551615 where c>2000
update a4 set e=99999999 where c in (0,1)
update a4 set e=99999999 where c=2020
create table d4(a int primary key, d decimal(5,2) unique, e smallint)
insert into d4 values(1,1.5,1),(2,2.5,2)
update d4 set e=18446744073709551615 where d=1.5
update d4 set e=18446744073709551615 where d in (1.5,2.5)
update d4 set e=18446744073709551615 where d='1.5'
select * from d4
