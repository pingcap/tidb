create table t(id int primary key,a int,unique key(a))
insert into t values(1,1),(1001,1001),(2001,2001),(3001,3001)
split table t between (0) and (4000) regions 4
begin pessimistic
insert into t values(1,5005),(1003,6003),(2003,7003)
rollback
