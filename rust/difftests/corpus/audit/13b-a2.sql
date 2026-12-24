create table t(a bigint primary key, b bigint, key ib(b))
insert into t values (1,1),(2,2),(100001,3),(100002,4),(200001,5),(200002,6),(300001,7),(300002,8)
split table t between (0) and (1000000) regions 10
select count(*) from t
set tidb_distsql_scan_concurrency=1
set tidb_max_keys_read=8
-- expect-diff: open audit finding
select * from t order by a
-- expect-diff: open audit finding
select a from t where a>=1 order by a
set tidb_max_keys_read=2
-- expect-diff: open audit finding
select a from t where a<100000 or (a>600000 and a<800000) order by a
select a from t order by a limit 2
select a from t order by a limit 2
select a from t order by a limit 2
set tidb_distsql_scan_concurrency=15
select a from t order by a limit 2
select a from t order by a limit 2
select a from t order by a limit 2
select a from t order by a limit 2
select a from t order by a limit 2
-- expect-diff: open audit finding
select a from t where a<100000 or a>600000 order by a
-- expect-diff: open audit finding
select a from t where a<100000 or a>600000
-- expect-diff: open audit finding
select a from t where a<100000 or a>600000
select @@tidb_max_keys_read
set tidb_max_keys_read=0
