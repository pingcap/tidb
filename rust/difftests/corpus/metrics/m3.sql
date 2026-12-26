begin
rollback
rollback
begin
insert into mt values (2,2)
rollback
select 1
rollback
begin
insert into mt values (2,2)
commit
