begin
insert into mt values (7001,2)
commit
begin
insert into mt values (7002,2)
insert into mt values (7003,2)
commit
delete from mt where a > 7000
