create table t(a int primary key, b int)
insert into t values(52,1) returning a
insert into t values(53,1)
