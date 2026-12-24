create table t(id int primary key, a int, b int, c varchar(20), key ia(a), key ib(b))
insert into t values(1,1,1,'x'),(2,1,1,null),(3,1,1,'q'),(4,1,1,'zz')
select /*+ use_index_merge(t,ia,ib) */ id from t where a=1 and b=1 and c is not null and c not like 'x%'
delete /*+ use_index_merge(t,ia,ib) */ from t where a=1 and b=1 and c not in ('x','y') and c not like 'z%'
select id from t
