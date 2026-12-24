create table t(id int primary key, d decimal(10,2), s varchar(20), j json, bd decimal(65,30))
insert into t values (1,-99999999.99,'2020','2',1.5),(2,1.10,'0.3','0.3',2),(3,5.55,'1.1','1.1',0.1)
-- expect-diff: open audit finding
select id, d%s, d%j, s%d, d%'0.3', bd%s from t
select id from t where d%s = 0.2
select id from t where d%s = 0.20000000000000007
-- expect-diff: open audit finding
select sum(d%s), max(d%j) from t
update t set bd=d%s
select id,bd from t
set tidb_enable_vectorized_expression=0
-- expect-diff: open audit finding
select id, d%s, d%j, s%d, d%'0.3', bd%s from t
