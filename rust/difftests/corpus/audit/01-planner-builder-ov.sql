create table a4(a varchar(6), b tinyint, c year, d int unsigned, e smallint, f bigint, g mediumint, primary key(b) nonclustered, unique key(c))
insert into a4 values ('ab',1,2020,1,1,1,1),('cd',2,1999,2,2,2,2),(null,3,0,3,3,3,3)
-- expect-diff: open audit finding
update a4 set b=18446744073709551615 where c in (0,'1')
-- expect-diff: open audit finding
update a4 set b=18446744073709551615 where c=2020
update a4 set b=18446744073709551615 where b=2
update a4 set e=18446744073709551615 where b=2
update a4 set f=18446744073709551615 where b=2
update a4 set g=18446744073709551615
update a4 set d=18446744073709551615 where b=2
update a4 set d=-1 where b=2
update a4 set d=4294967296 where b=2
update a4 set e=18446744073709551614+0 where b=2
update a4 set e=cast(18446744073709551614 as unsigned) where b=2
-- expect-diff: open audit finding
select * from a4 order by a
insert into a4 values('z',18446744073709551615,2001,1,1,1,1)
insert into a4(b,e) values(9,18446744073709551615)
insert into a4(b,f) values(9,18446744073709551615)
insert into a4(b,e) values(9,1) on duplicate key update e=18446744073709551615
insert into a4(b,e) values(9,1) on duplicate key update e=18446744073709551615
-- expect-diff: open audit finding
insert into a4(b,e) select 10,18446744073709551615
create table u(x bigint unsigned)
insert into u values(18446744073709551615),(9223372036854775808)
-- expect-diff: open audit finding
insert into a4(b,e) select 11,x from u limit 1
update a4,u set a4.e=u.x
prepare s from 'update a4 set e=? where b=2'
set @v=18446744073709551615
execute s using @v
execute s using @v
-- expect-diff: open audit finding
select * from a4 order by a,b
set sql_mode=''
update a4 set e=18446744073709551615 where b=2
update a4 set f=18446744073709551615 where b=2
insert into a4(b,e,f,g) values(12,18446744073709551615,18446744073709551615,18446744073709551615)
show warnings
-- expect-diff: open audit finding
select * from a4 order by a,b
