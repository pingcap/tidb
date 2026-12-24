create table t85 (a varchar(10) as (concat(b,'x')) not null comment 'c', b varchar(5) comment 'bb')
show create table t85
show full columns from t85
select column_name,column_comment from information_schema.columns where table_schema=database() and table_name='t85'
create table t86 (a varchar(10) as (concat(b,'x')) comment 'c', b varchar(5) comment 'bb')
show create table t86
create table t87 (a varchar(10) as (concat(b,'x')) stored comment 'c', b varchar(5) comment 'bb')
show create table t87
create table t88 (a varchar(10) as (concat(b,'x')) stored not null comment 'c', b varchar(5) comment 'bb', c int not null comment 'cc', d timestamp not null default now() on update now() comment 'dd', e int auto_increment key comment 'ee', f bigint default null comment 'ff')
show create table t88
-- expect-diff: open audit finding
create table u1 (a int) partition by key() partitions 3
create table u2 (a int unique) partition by key() partitions 3
create table u3 (a int not null unique, b int) partition by key() partitions 3
show create table u3
-- expect-diff: open audit finding
insert into u1 values (1),(2),(3)
-- expect-diff: open audit finding
select * from u1 where a=2
