create table t(id int primary key,a int,b int,unique key(a),key(b))
insert into t values(1,1,1),(2,2,2),(3,3,3)
set transaction_isolation='READ-COMMITTED'
begin pessimistic
commit
