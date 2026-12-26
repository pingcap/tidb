create table t127(a tinyint auto_increment primary key, b int)
insert into t127 values(127,1)
insert ignore into t127(b) select 5
insert ignore into t127(b) values(5)
insert ignore into t127(b) select 5 on duplicate key update b=9
select * from t127
create table p(a int, b int) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))
insert ignore into p values(1,1),(999,1) on duplicate key update b=2
select * from p
insert ignore into p values(999,1),(1,1) on duplicate key update b=2
insert ignore into p partition(p0) values(1,1),(12,1) on duplicate key update b=2
insert ignore into p values(1,1),(999,1)
select * from p
create table pu(a int, b int, unique(a)) partition by range(a) (partition p0 values less than(10), partition p1 values less than(20))
insert into pu values(1,1)
insert ignore into pu values(1,1),(999,1) on duplicate key update b=2
insert ignore into pu values(1,1),(999,1),(2,1) on duplicate key update b=2
insert ignore into pu values(999,1),(2,1) on duplicate key update b=2
insert ignore into pu values(999,1) on duplicate key update b=2
insert ignore into pu partition(p0) values(1,1),(12,1) on duplicate key update b=2
insert ignore into pu select 1,1 union all select 999,1 on duplicate key update b=3
select * from pu
create table ai(id int auto_increment primary key, b int)
alter table ai alter column id drop default
insert into ai(b) values(1)
insert into ai(b) select 1
insert into ai values(null,1)
insert into ai(b) values(1),(2)
insert into ai values(default,5)
insert ignore into ai(b) values(1),(2)
insert ignore into ai(b) select 1
replace into ai(b) values(1)
set sql_mode=''
insert into ai(b) values(1),(2)
insert into ai(b) select 1 union all select 2
select * from ai
set sql_mode=default
create table ge(a int, b int as (a+1) virtual not null, c int as (a+2) stored not null, d int as (a) virtual)
insert into ge(a) values(1)
insert into ge(a,c) values(2,default)
update ge set c=default
update ge set b=default
update ge set d=default
update ge set a=5, c=default
select * from ge
update ge x join ge y set x.c=default
set sql_mode=''
update ge set c=default
update ignore ge set c=default
set sql_mode=default
update ignore ge set c=default
select * from ge
insert into ge(a) values(5) on duplicate key update c=default
