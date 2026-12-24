create table t(id int primary key, b varchar(10), i int, j json, d datetime)
insert into t values(1,'a',1,'1','2020-01-01'),(2,null,null,null,null)
-- expect-diff: open audit finding
select id from t where not (b ilike null)
select 1
select id from t where not (b like null)
select id from t where b not regexp null
-- expect-diff: open audit finding
select id, not (b ilike null) from t
-- expect-diff: open audit finding
select id, b ilike null, (b ilike null) is null, (b ilike null)+1, -(b ilike null), if(b ilike null,1,2), (b ilike null) and 1, (b ilike null) or 1, (b ilike null) xor 1, ifnull(b ilike null, 3) from t
-- expect-diff: open audit finding
select id from t where (b ilike null) is null
-- expect-diff: open audit finding
select id from t where (b ilike null) = 1
select id from t where b ilike 'a' escape null
-- expect-diff: open audit finding
select id from t where not (null ilike b)
-- expect-diff: open audit finding
select id from t where not (b ilike (select null))
-- expect-diff: open audit finding
select id from t where not (b ilike cast(null as char))
prepare p from 'select id from t where not (b ilike ?)'
set @n=null
-- expect-diff: open audit finding
execute p using @n
-- expect-diff: open audit finding
select max(b ilike null) from t
select id, (b ilike null)|1, ~(b ilike null), concat(b ilike null), cast(b ilike null as char), abs(b ilike null), (b ilike null) in (1,2), (b ilike null) between 0 and 1, json_array(b ilike null), case when b ilike null then 1 else 2 end from t
select id from t order by b ilike null, id
select b ilike null x, count(*) from t group by x
-- expect-diff: open audit finding
select sum(b ilike null), group_concat(b ilike null) from t
insert into t(id,i) select id+10, b ilike null from t
select count(*) from t
-- expect-diff: open audit finding
delete from t where not (b ilike null)
select 2
