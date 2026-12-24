create table t(a bigint primary key, b varchar(200), key ib(b))
insert into t with recursive c as (select 1 n union all select n+1 from c where n<900) select n, repeat(md5(n),6) from c
split table t between (0) and (1000) regions 16
-- expect-diff: open audit finding
select /*+ max_execution_time(1) */ count(*) from t where sha2(repeat(b,20),512) > '5' and sha2(repeat(b,30),512) > '5' and md5(repeat(b,40))>'1'
-- expect-diff: open audit finding
select /*+ max_execution_time(1) use_index(t,ib) */ a, b from t where b > '0' order by b limit 700,5
set max_execution_time=1
-- expect-diff: open audit finding
select a.a from t a, t b where a.b<b.b and a.a%7=1 and b.a%5=2 order by a.a limit 3
set max_execution_time=0
