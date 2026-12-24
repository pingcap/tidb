create table t(i int primary key, a bigint, k int, key(k))
insert into t values(1,9223372036854775807,1),(2,2,2)
alter table t add column w bigint as (a+1) virtual
select /*+ inl_join(t2) */ t1.i from t t1 join t t2 on t1.i=t2.i and t1.k=t2.k
select /*+ use_index_merge(t) */ i from t where i=1 or k=3
select /*+ use_index(t,k) */ a from t where k=1
select i,a from t where i=1 for update
select i,a from t where a=9223372036854775807 for update
prepare p from 'select i,a from t where i=?'
set @a=1
execute p using @a
execute p using @a
update t set k=5 where k=2
-- expect-diff: open audit finding
replace into t(i,a) values(1,3)
-- expect-diff: open audit finding
insert into t(i,a) values(1,3) on duplicate key update a=4
select * from t
delete from t where k=1
delete from t where i=1
delete from t where i in (1,2)
