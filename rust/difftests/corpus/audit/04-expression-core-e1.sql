create table t(a int, b varchar(20), key(a))
insert into t values (1,'x'),(2,'3x'),(null,null)
-- expect-diff: open audit finding
select a from t where json_extract(b,'$.a')
select json_extract(b,'$.a') from t
select /*+ inl_join(t2) */ t1.a from t t1 join t t2 on t1.a=t2.a where json_extract(concat(t1.b,t2.b),'$.a')
-- expect-diff: open audit finding
select a from t where b regexp '('
select a from t where a=1 having json_extract(b,'$.a')
-- expect-diff: open audit finding
select max(json_extract(b,'$.a')) from t
-- expect-diff: open audit finding
select a from t where cast(b as json)=1
-- expect-diff: open audit finding
delete from t where json_extract(b,'$.a')
update t set a=json_extract(b,'$.a')
insert into t select json_extract(b,'$.a'),b from t
