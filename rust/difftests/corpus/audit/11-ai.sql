-- expect-diff: open audit finding
create table a1(id bigint auto_increment primary key nonclustered, v int) auto_id_cache 1
-- expect-diff: open audit finding
insert into a1(v) values (1),(2)
-- expect-diff: open audit finding
select * from a1
-- expect-diff: open audit finding
insert into a1 values (9223372036854775806, 3)
-- expect-diff: open audit finding
insert into a1(v) values (4)
-- expect-diff: open audit finding
insert into a1(v) values (5)
-- expect-diff: open audit finding
create table a2(id bigint unsigned auto_increment primary key, v int) auto_id_cache 1
-- expect-diff: open audit finding
insert into a2 values (18446744073709551614, 3)
-- expect-diff: open audit finding
insert into a2(v) values (4)
-- expect-diff: open audit finding
insert into a2(v) values (5)
-- expect-diff: open audit finding
create table a3(id tinyint auto_increment primary key, v int) auto_id_cache 1
-- expect-diff: open audit finding
insert into a3 values (126,1)
-- expect-diff: open audit finding
insert into a3(v) values (4)
-- expect-diff: open audit finding
insert into a3(v) values (5)
set @@auto_increment_increment=10, @@auto_increment_offset=5
-- expect-diff: open audit finding
create table a4(id int auto_increment primary key, v int) auto_id_cache 1
-- expect-diff: open audit finding
insert into a4(v) values (1),(2),(3)
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
alter table a4 auto_increment=100
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
alter table a4 force auto_increment=50
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
show table a4 next_row_id
-- expect-diff: open audit finding
insert into a4 values (-5, 1)
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
update a4 set id=1000 where id=5
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
truncate table a4
-- expect-diff: open audit finding
insert into a4(v) values (1)
-- expect-diff: open audit finding
select * from a4
-- expect-diff: open audit finding
rename table a4 to a5
-- expect-diff: open audit finding
insert into a5(v) values (1)
-- expect-diff: open audit finding
select * from a5
set @@auto_increment_increment=1, @@auto_increment_offset=1
-- expect-diff: open audit finding
create table a6 like a5
-- expect-diff: open audit finding
insert into a6(v) values (1)
-- expect-diff: open audit finding
select * from a6
-- expect-diff: open audit finding
create table a7(id int primary key auto_increment, v int) auto_increment=500 auto_id_cache 1
-- expect-diff: open audit finding
insert into a7(v) values (1),(2)
-- expect-diff: open audit finding
select * from a7
-- expect-diff: open audit finding
show create table a7
-- expect-diff: open audit finding
show table a7 next_row_id
