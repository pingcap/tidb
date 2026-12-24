create table t1(a int primary key,b int,c int)
create table t2(a int primary key,b int,c int)
create table t3(a int primary key,b int,c int)
set sql_select_limit=1
show tables
show tables like 't3'
show tables where Tables_in_x='t3' or 1=1
show columns from t1
show columns from t1 like 'c'
show full columns from t1
-- expect-diff: open audit finding
desc t1
desc t1 c
-- expect-diff: open audit finding
describe t1
-- expect-diff: open audit finding
explain t1
show index from t1
-- expect-diff: open audit finding
show databases like 'mysql'
show collation like 'utf8mb4_bin'
show full tables like 't3'
show create table t1
-- expect-diff: open audit finding
show grants
show triggers
show plugins
show privileges
set sql_select_limit=0
-- expect-diff: open audit finding
desc t1
show columns from t1
show create table t1
show tables
show warnings
-- expect-diff: open audit finding
show grants
show databases
show charset like 'utf8mb4'
