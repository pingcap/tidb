set sql_mode=''
create table g1(i int primary key, s varchar(10), w int as (cast(s as signed)) virtual)
create table g2(i int primary key, s varchar(10), w int as (cast('12abc' as signed)+i) virtual)
create table g3(i int, s varchar(10), y date as (date_add('2020-02-30', interval i day)) virtual, z int as (s/0) virtual)
insert into g1(i,s) values(1,'1a')
insert into g2(i,s) values(1,'1a')
insert into g3(i,s) values(1,'1a')
-- expect-diff: open audit finding
show warnings
select i,s from g1 where i=1
show warnings
select w from g1 where i=1
show warnings
select i,s from g1
show warnings
select w from g1
show warnings
select i,s from g2 where i=1
show warnings
select i,s from g2
show warnings
select w from g2 where i=1
-- expect-diff: open audit finding
show warnings
select w from g2
show warnings
select i from g3
show warnings
select y from g3
show warnings
select z from g3
show warnings
set sql_mode='STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ZERO_DATE,NO_ZERO_IN_DATE'
update g1 set i=5 where i=1
show warnings
update g3 set i=5
show warnings
update g3 set s='1'
show warnings
delete from g3
show warnings
delete from g1
show warnings
delete from g2
show warnings
insert into g1(i,s) values(6,'6b')
show warnings
insert into g1(i,s) values(7,'7')
update g1 set s='7b'
show warnings
insert into g3(i,s) values(1,'1a')
show warnings
insert ignore into g3(i,s) values(1,'1a')
-- expect-diff: open audit finding
show warnings
select * from g3
select * from g1
