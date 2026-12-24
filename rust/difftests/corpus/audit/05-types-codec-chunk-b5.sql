create table t(id int primary key,j json)
insert into t values(1,'-0'),(2,'0'),(3,'-0.0'),(4,'0.0'),(5,'[-0]'),(6,'[1]'),(7,'[1,2]'),(8,'{"a":1,"b":2}')
select id,j,json_type(j) from t
select count(distinct j) from t where id<5
select id from t where j=0
select min(id),count(*) from t group by j
select id,json_extract(j,'$[last-1 to last]'),json_extract(j,'$[last-1]'),json_extract(j,'$[last-5 to 0]'),json_extract(j,'$[last-2 to last-1]') from t
select id,json_contains_path(j,'one','$[last-1 to last]') from t
select id from t where json_extract(j,'$[last-1 to last]') is not null
-- expect-diff: open audit finding
select id,json_set(j,'$."*"',9) from t
select id,json_extract(j,'$."*"') from t
select id,json_remove(j,'$."*"') from t
update t set j=json_set(j,'$."*"',9) where id=8
-- expect-diff: open audit finding
select j from t where id=8
select json_extract('[1]','$[last-1 to last]')
select cast('-0' as json),json_type('-0'),json_array(-0),json_extract('{"a":-0}','$.a')
select a.id,b.id from t a join t b on a.j=b.j where a.id<5 and b.id<5
select /*+ merge_join(a,b) */ a.id,b.id from t a join t b on a.j=b.j where a.id<5 and b.id<5
select /*+ hash_join(a,b) */ a.id,b.id from t a join t b on a.j=b.j where a.id<5 and b.id<5
explain format='brief' select /*+ merge_join(a,b) */ a.id,b.id from t a join t b on a.j=b.j
