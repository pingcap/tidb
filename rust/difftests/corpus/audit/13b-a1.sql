create table t(a bigint primary key, b bigint, c varchar(20), d decimal(10,2), key ib(b))
insert into t values (1,1,'a',1.1),(2,9223372036854775807,'b',2.2),(3,3,'c',3.3),(4,null,null,null)
select a from t where a+9223372036854775807 > 0 order by a
select a from t where b*2 > 0 order by a
-- expect-diff: open audit finding
select sum(b+1) from t
select a from t where d/0 is null order by a
select a from t where cast(c as signed)=0 order by a
show warnings
select a from t use index(ib) where b>0 and b+b>0
select /*+ read_from_storage(tiflash[t]) */ count(*) from t
select @@tidb_max_keys_read
set tidb_max_keys_read=2
select * from t
select * from t limit 1
select * from t limit 2
select * from t use index(ib) where b>=0
select count(*) from t where a<=2
select * from t where a in (1,2)
select * from t where a in (1,2,3)
select a.a from t a join t b on a.a=b.a where a.a<=1
select a.a from t a join t b on a.b=b.b where a.a<=1 and b.a<=1
set tidb_max_keys_read=3
select a.a from t a join t b on a.a=b.a where a.a<=1
set tidb_max_keys_read=0
