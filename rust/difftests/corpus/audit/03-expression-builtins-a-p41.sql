create table z(id int primary key,d3 datetime(3),r double)
insert into z values(1,'2024-01-31 10:11:12.345',0)
begin
insert into z values(2,'2024-01-31 10:11:12.345',0)
update z set r=unix_timestamp(d3)*1e0
select count(*) from z
rollback
select count(*) from z
