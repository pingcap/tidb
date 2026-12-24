create table t(i int primary key, a bigint, j varchar(20), key(a), unique key uj(j))
insert into t values(1,9223372036854775807,'x'),(2,2,'{}'),(3,3,'3')
alter table t add column w bigint as (a+1) virtual, add column jj json as (cast(j as json)) virtual
select i,a from t where i=1
select i from t where i in (1,2)
select i,j from t where j='x'
-- expect-diff: open audit finding
select i,w from t where i=1
select i from t
select i from t where a>5
select i from t where a=9223372036854775807
-- expect-diff: open audit finding
update t set j='y' where i=1
delete from t where i=1
select count(*) from t
delete from t
select count(*) from t
select i,a from t where i=1 for update
select t1.i from t t1 join t t2 on t1.i=t2.i
select /*+ inl_join(t2) */ t1.i from t t1 join t t2 on t1.i=t2.i
select /*+ use_index_merge(t) */ i from t where i=1 or a=3
prepare p from 'select i,a from t where i=?'
set @a=1
execute p using @a
execute p using @a
