create table y (a int, b year default 1.5)
insert into y(a) values(1)
select a,b from y
drop table y
