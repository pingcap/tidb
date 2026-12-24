create table s(id bigint primary key, v longtext)
create table t(id bigint primary key, v longtext)
set cte_max_recursion_depth=100000
insert into s with recursive c as (select 1 x union all select x+1 from c where x<15000) select x,repeat('a',2000) from c
insert into s values(999999,'z')
insert into t values(999999,'old')
set tidb_dml_type='bulk'
insert into t select * from s
-- expect-diff: open audit finding
select @@tidb_last_txn_info like '%"pipelined":true%'
set tidb_dml_type='standard'
set @t=now(6)
insert into t values(5,'n')
select count(*) from t
