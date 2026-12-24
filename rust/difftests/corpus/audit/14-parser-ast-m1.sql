select @@sql_mode
-- expect-diff: open audit finding
create table y104(a varchar(16384))
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
show create table y104
-- expect-diff: open audit finding
create table y1(a varchar(65535))
create table y2(a varbinary(65536))
create table z60(b int, a int as (b) comment 'x')
show create table z60
create table z61(b int, a int as (1) comment 'x')
show create table z61
create table z62(b int, a int comment 'x' as (b))
show create table z62
create table z63(b int, a int as (`b`) virtual comment 'x', c varchar(5) as (concat(`b`,'a')) comment 'x')
show create table z63
