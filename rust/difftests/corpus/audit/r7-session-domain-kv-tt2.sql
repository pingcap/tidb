use r7s
create table if not exists real1(a int)
insert into real1 values (7)
create temporary table tl(a int)
insert into tl values (1)
create global temporary table if not exists tg(a int) on commit delete rows
set @@tidb_read_staleness=-1
-- expect-diff: open audit finding
select * from tl
select * from tg
set @@tidb_read_staleness=0
start transaction read only as of timestamp now(6) - interval 1 second
-- expect-diff: open audit finding
select * from tl
select * from tg
insert into tl values (3)
commit
set transaction read only as of timestamp now(6) - interval 1 second
-- expect-diff: open audit finding
select * from tl
select * from tl
set tidb_snapshot=now()
select * from tl
select * from tg
set tidb_snapshot=''
drop table tg
drop table real1
