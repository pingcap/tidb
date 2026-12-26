drop table if exists mt
create table mt(a int primary key, b int)
insert into mt values (1,1)
insert into mt values (1,1)
select * from mt
select * from mt where a=1
select 1
select nope from mt
select * from nope
update mt set b=5 where a=77
begin
insert into mt values (2,2)
commit
begin
insert into mt values (3,3)
rollback
set @a=1
begin optimistic
insert into mt values (1,1)
commit
