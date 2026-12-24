-- expect-diff: open audit finding
create table x1(a varchar(70000))
-- expect-diff: open audit finding
show create table x1
drop table if exists x1
-- expect-diff: open audit finding
create table x1(a varchar(16384))
drop table if exists x1
create table x1(a varchar(16383))
drop table if exists x1
-- expect-diff: open audit finding
create table x1(a varchar(70000) character set latin1)
drop table if exists x1
create table x1(a varchar(65535) character set latin1)
drop table if exists x1
-- expect-diff: open audit finding
create table x1(a varchar(65536) character set ascii)
drop table if exists x1
create table x1(a varbinary(65536))
drop table if exists x1
-- expect-diff: open audit finding
create table x1(a varchar(30000) character set utf8)
drop table if exists x1
-- expect-diff: open audit finding
create table x1(a varchar(70000), b int)
drop table if exists x1
create table x1(b int)
-- expect-diff: open audit finding
alter table x1 add column a varchar(70000)
-- expect-diff: open audit finding
alter table x1 modify b varchar(70000)
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
show create table x1
create table x2(a char(256))
set sql_mode=''
create table x3(a varchar(70000))
show warnings
show create table x3
create table x4(a varbinary(70000))
show create table x4
alter table x1 add column c varchar(70000)
-- expect-diff: open audit finding
show create table x1
create table x5(a char(256))
