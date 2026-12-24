create table y (a int, b year default 1.5)
insert into y(a) values (1)
select * from y
show create table y
select column_name,column_default from information_schema.columns where table_schema=database() and table_name='y'
create table y2 (a int)
insert into y2 values (1)
select * from y2
alter table y add column c int
alter table y drop column b
select * from y
drop table y
-- expect-diff: open audit finding
create table ts1 (a int, b timestamp default curdate())
-- expect-diff: open audit finding
create table ts2 (a int, b timestamp default (current_date))
create table ts3 (a int, b datetime default curdate())
create table ts4 (a int, b date default curdate())
-- expect-diff: open audit finding
insert into ts1(a) values (1)
