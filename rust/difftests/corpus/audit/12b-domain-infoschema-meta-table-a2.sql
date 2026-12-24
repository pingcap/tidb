create table t(id int auto_increment, v int, key(id))
insert into t(v) values(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12)
alter table t auto_id_cache 100
set auto_increment_increment=5, auto_increment_offset=3
insert into t(v) values(100),(101)
select * from t where v>=100
set auto_increment_increment=1, auto_increment_offset=1
create table p(id int auto_increment primary key, v int)
insert into p(v) values(1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12)
rename table p to p2
alter table p2 auto_id_cache 200
set auto_increment_increment=10, auto_increment_offset=5
insert into p2(v) values(100)
insert into p2(v) values(100)
select * from p2 where v>=100
set auto_increment_increment=1, auto_increment_offset=1
create table m(id bigint auto_increment primary key, v int)
alter table m auto_increment=9223372036854775807
-- expect-diff: open audit finding
insert into m(v) values(1)
insert into m(v) values(1)
-- expect-diff: open audit finding
select * from m
create table m2(id bigint auto_increment primary key, v int) auto_increment=9223372036854775806
insert into m2(v) values(1)
insert into m2(v) values(1)
insert into m2(v) values(1)
select * from m2
create table m3(id bigint unsigned auto_increment primary key, v int)
alter table m3 auto_increment=18446744073709551615
-- expect-diff: open audit finding
insert into m3(v) values(1)
insert into m3(v) values(1)
-- expect-diff: open audit finding
select * from m3
create table n1(id bigint unsigned auto_increment primary key, v int)
insert into n1(v) values(1)
-- expect-diff: open audit finding
show table n1 next_row_id
create table n2(id int unsigned auto_increment primary key, v int)
insert into n2 values(5,1)
show table n2 next_row_id
insert into n2(v) values(1)
show table n2 next_row_id
create table n3(id bigint auto_increment primary key, v int)
insert into n3(v) values(1)
show table n3 next_row_id
create table n4(a int)
insert into n4 values(1)
show table n4 next_row_id
create table r1(id bigint auto_random primary key, v int)
insert into r1(v) values(1)
show table r1 next_row_id
create table r2(id bigint unsigned auto_random(3) primary key, v int)
insert into r2(v) values(1)
-- expect-diff: open audit finding
show table r2 next_row_id
