create table t1(a int primary key,b int)
create table t2(a int primary key,b int)
insert into t1 values(1,1),(2,2),(3,3),(4,4)
set sql_select_limit=2
select * from t1 order by a
select * from t1 order by a limit 3
(select * from t1 order by a)
(select * from t1 order by a limit 3)
select * from t1 union all select * from t1 order by a
(select * from t1 order by a) union all (select * from t1 order by a) order by a limit 5
select a from t1 where a in (select a from t1) order by a
select count(*) from (select * from t1) s
with c as (select * from t1) select * from c order by a
with c as (select * from t1) select a from c union all select a+10 from c order by a
table t1 order by a
table t1 order by a limit 3
values row(1),row(2),row(3)
insert into t2 select * from t1
select count(*) from t2
create view v1 as select * from t1
select count(*) from v1
select * from v1 order by a
show tables
show columns from t1
show index from t1
show collation like 'utf8mb4%'
-- expect-diff: open audit finding
show databases like 'mysql'
show warnings
show create table t1
show engines
show charset
explain format='brief' select * from t1
explain format='brief' insert into t2 select * from t1
explain format='brief' select * from t1 union all select * from t1
prepare s from 'select * from t1 order by a'
execute s
set sql_select_limit=3
execute s
set sql_select_limit=default
execute s
set sql_select_limit=0
select * from t1
select * from t1 where a=1
select * from t1 for update
select 1
show tables
do 1
select a from t1 order by a limit 1
-- expect-diff: open audit finding
desc t1
set sql_select_limit=1
select * from t1 except select * from t2
select * from t1 intersect select * from t1 order by a
delete from t2
select count(*) from t2
