begin
insert into nt values(1)
create table a1(id int primary key, v int)
insert into a1 values(1,1)
begin optimistic
insert into a1 values(1,2)
-- expect-diff: open audit finding
commit
begin optimistic
insert into a1 values(1,2)
select 1
-- expect-diff: open audit finding
commit
