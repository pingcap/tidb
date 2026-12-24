create table a(id int primary key, x int)
set tidb_isolation_read_engines='tiflash,tidb'
explain insert into a select * from a
-- expect-diff: open audit finding
insert into a select * from a
-- expect-diff: open audit finding
prepare s from 'insert into a select * from a'
execute s
explain update a set x=1
-- expect-diff: open audit finding
update a set x=1
