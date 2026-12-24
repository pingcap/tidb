create table t(id int primary key, a int, b int, c varchar(20), d varchar(20), k int, key iac(a,c,k), key ibc(b,c,k), key iack(a,c,d,k), key ibck(b,c,d,k))
insert into t values(1,1,1,'x','x',5),(2,1,2,null,'q',4),(3,2,1,'q','x',3),(4,1,1,'zz','zz',2),(5,1,2,'q','q',1),(6,2,1,'x','q',0)
select /*+ use_index_merge(t,iac,ibc) */ id from t where (a=1 or b=1) and c is not null and c not like 'x%' order by k limit 5
select /*+ use_index_merge(t,iac,ibc) */ id from t where (a=1 or b=1) and c not in ('x') and c not like 'z%' order by k limit 5
select /*+ use_index_merge(t,iac,ibc) */ id from t where ((a=1 and c='q') or (b=1 and c='q')) and c not in ('x') and c not like 'q%' order by k limit 5
explain select /*+ use_index_merge(t,iac,ibc) */ id from t where ((a=1 and c='q') or (b=1 and c='q')) and c not in ('x') and c not like 'q%' order by k limit 5
select /*+ use_index_merge(t,iac,ibc) */ id from t where (a=1 and c='q' or b=1 and c='zz') and c not in ('x') and c not like 'q%' order by k limit 5
select /*+ use_index_merge(t,iack,ibck) */ id from t where (a=1 or b=1) and c is not null and d is not null and d not like 'q%' and c not like 'x%' order by id
select /*+ use_index_merge(t,iack,ibck) */ id from t where (a=1 and c='q' and d='q' or b=1 and c='q' and d='x') and c not like 'q%' and d not like 'x%' order by k limit 3
select /*+ use_index_merge(t,iac,ibc) */ id from t where (a=1 or b=1) and c is not null and c not like 'x%' and c <> 'q' order by k limit 5
