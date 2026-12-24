create table t(id int primary key,a decimal(65,30),b decimal(65,30),q decimal(20,10),p decimal(20,10),m decimal(12,2))
insert into t values(1,5,5.5,3.5,1.1,2.25),(2,10,99.5,7.1234567891,0.3333333333,3.33),(3,1,3,1,7,8.15)
explain select a/3,count(*) from t group by a/3
-- expect-diff: open audit finding
select p/q,count(*) from t group by p/q
-- expect-diff: open audit finding
select count(distinct p/q) from t
-- expect-diff: open audit finding
select count(*) from t t1 join t t2 on t1.p/t1.q=t2.p/t2.q
select m/3,count(*) from t group by m/3
select m/q,count(*) from t group by m/q
select p*q/3,count(*) from t group by p*q/3
-- expect-diff: open audit finding
select /*+ stream_agg() */ a/3,count(*) from t group by a/3
-- expect-diff: open audit finding
select /*+ hash_agg() */ a/3,count(*) from t group by a/3
-- expect-diff: open audit finding
select /*+ hash_agg() */ p/q,count(*) from t group by p/q
select /*+ hash_agg() */ p/q x,count(*) from t group by x,id
-- expect-diff: open audit finding
select distinct p/q from t
-- expect-diff: open audit finding
select /*+ hash_agg() */ distinct a/3 from t
-- expect-diff: open audit finding
select p/q from t union select 1.5
-- expect-diff: open audit finding
select row_number() over (partition by p/q order by id) from t
-- expect-diff: open audit finding
select id from t where p/q in (select q/p from t)
-- expect-diff: open audit finding
select p*p*p*p,count(*) from t group by p*p*p*p
-- expect-diff: open audit finding
select /*+ hash_agg() */ avg(p),count(*) from t group by p*p*p*p
