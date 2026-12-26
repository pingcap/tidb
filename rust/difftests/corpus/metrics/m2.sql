drop table if exists tz9
create table tz9 (id int primary key)
begin
insert into tz9 values (1)
commit
begin
insert into tz9 values (2)
rollback
drop table tz9
