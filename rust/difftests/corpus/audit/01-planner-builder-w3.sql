create table a(id int primary key, x int, s varchar(20))
create table b(id int primary key, x int)
insert into a values(1,1,'a')
select 1/0
insert into b values(1,@@warning_count)
select 1/0
insert into b select 2,@@warning_count
select * from nosuch
insert into b values(3,@@error_count)
select 1/0
update b set x=@@warning_count where id=1
select * from nosuch
update b set x=@@error_count where id=2
select * from b order by id
select 1/0
insert into a values(2,1,@@warning_count)
select 1/0
select @@warning_count
select 1/0
select 1/0
set @a=@@warning_count
select @a
select * from a order by id
insert into b values(10,last_insert_id())
insert high_priority into b values(11,1)
insert low_priority into b values(12,1)
update low_priority b set x=2 where id=11
delete low_priority quick ignore from b where id=11
insert delayed into b values(13,1)
show warnings
replace delayed into b values(13,1)
show warnings
insert into b select 20,row_count()
insert into b values(21,row_count())
insert into b values(22,found_rows())
select sql_calc_found_rows * from b limit 1
insert into b values(23,found_rows())
select * from b order by id
