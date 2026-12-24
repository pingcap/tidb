create table z60(b int, a int as (b) comment 'x', c varchar(5) as ('a') not null comment 'y')
show full columns from z60
-- expect-diff: open audit finding
create table a1(a varchar(16384) charset utf8mb4)
-- expect-diff: open audit finding
create table a2(a varchar(16384)) charset utf8mb4
-- expect-diff: open audit finding
create table a3(a varchar(21846) charset utf8)
-- expect-diff: open audit finding
create table a4(a varchar(21846)) charset utf8
create table a5(b int)
-- expect-diff: open audit finding
alter table a5 add column a varchar(16384)
-- expect-diff: open audit finding
alter table a5 add column a2 varchar(16384) charset utf8mb4
-- expect-diff: open audit finding
alter table a5 modify b varchar(16384)
-- expect-diff: open audit finding
create table a6(a varchar(65535))
-- expect-diff: open audit finding
insert into a6 values (repeat('中',60000))
-- expect-diff: open audit finding
select length(a) from a6
-- expect-diff: open audit finding
create table a7(a varchar(65536))
-- expect-diff: open audit finding
create table a8(a varchar(70000) charset latin1)
create table a9(a char(256))
-- expect-diff: open audit finding
create table a10(a varchar(100000)) charset latin1
