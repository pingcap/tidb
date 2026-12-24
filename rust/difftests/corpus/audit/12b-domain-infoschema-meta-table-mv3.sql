create table t(a int primary key, j json, b int, key k((cast(j as signed array))), unique key u((cast(j as char(10) array)), b))
insert into t values (1,'[]',1),(2,'[1,2,2]',2),(3,null,3),(4,'3',4),(5,'[1.0,1]',5)
update t set j='[]' where a=2
update t set j='[5,6]' where a=1
update t set b=9 where a=1
update t set j='[]', b=10 where a=1
replace into t values (1,'[]',1),(4,'[]',4)
delete from t where a=1
admin check table t
select * from t
insert into t values (7,'["a","b"]',7)
insert into t values (8,'[1,null]',8)
insert into t values (9,'{"a":1}',9)
begin
update t set j='[7]' where a=2
update t set j='[]' where a=2
select a from t where 7 member of (j)
admin check table t
commit
admin check table t
select /*+ use_index_merge(t,k) */ a from t where json_overlaps(j,'[1,7]')
