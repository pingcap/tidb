create table n(id int)
insert into n values(1)
create table c as select current_role() r
show create table c
create view v1 as select current_role() r,version() w,user() u from n
-- expect-diff: open audit finding
desc v1
