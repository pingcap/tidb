create table ca(id int primary key, a int, key(a))
insert into ca values(1,1),(2,2)
create table p(id int primary key, a int, key(a))
insert into p values(1,1),(2,2)
create global temporary table g(id int primary key, a int, key(a)) on commit delete rows
create temporary table l(id int primary key, a int, key(a))
insert into l values(1,1)
set tidb_read_staleness=-1
-- expect-diff: open audit finding
select * from l
-- expect-diff: open audit finding
select * from l where id=1
select * from g
select * from g where id=1
select * from p
set tidb_read_staleness=0
start transaction read only as of timestamp now(6)-interval 1 second
-- expect-diff: open audit finding
select * from l
-- expect-diff: open audit finding
select * from l where id=1
select * from g
select * from g where id=1
select * from p
commit
set tidb_snapshot=now(6)-interval 1 second
select * from l
select * from l where id=1
select * from g
select * from p
insert into p values(5,5)
set tidb_snapshot=''
insert into p values(5,5)
-- expect-diff: open audit finding
insert into p select * from p as of timestamp now(6)-interval 1 second where id=1 on duplicate key update a=9
select * from p
-- expect-diff: open audit finding
update p set a=1 where id in (select id from p as of timestamp now(6)-interval 1 second)
