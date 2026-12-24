create table t(id int primary key,a int,b varchar(10),c int,key(a),key(b,c))
insert into t values(1,1,'a',5),(2,2,'b',4),(3,2,'c',null),(4,null,'a',2),(5,5,null,1)
set tidb_max_chunk_size=32
-- expect-diff: open audit finding
with c as (select 1 from t group by a with rollup) select count(*) from c x, c y
with c as (select count(*) from t group by a+1 with rollup) select count(*) from c x, c y
-- expect-diff: open audit finding
with c as (select /*+ stream_agg() */ count(*) from t group by a with rollup) select count(*) from c x, c y
with c as (select /*+ no_merge() */ a from t group by a with rollup) select * from c
-- expect-diff: open audit finding
with c as (select /*+ hash_agg() */ count(*) from t group by c with rollup) select count(*) from c x, c y
-- expect-diff: open audit finding
with c as (select count(*) from t group by c with rollup limit 1) select count(*) from c x, c y
create table s as select 1
set @@tidb_opt_agg_push_down=1
-- expect-diff: open audit finding
with c as (select count(*) from t group by c with rollup) select count(*) from c x, c y
