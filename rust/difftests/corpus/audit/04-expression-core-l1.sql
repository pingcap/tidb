create table t(a int)
insert into t values (1),(2)
prepare p from 'select get_lock("p1",0)'
select is_used_lock('p1') is null
explain format='brief' select get_lock('e1',0)
select is_used_lock('e1') is null
explain format='brief' select a from t where get_lock('e2',0)=1
select is_used_lock('e2') is null
select release_all_locks()
select get_lock('x',0),get_lock('x',0)
select release_all_locks()
select get_lock('y',0) from t
select release_all_locks()
select get_lock('z',0) from t where 1=0
select is_used_lock('z') is null
select if(0,get_lock('w',0),5)
select is_used_lock('w') is null
select case when 1 then 5 else get_lock('w2',0) end
select is_used_lock('w2') is null
select get_lock('q',0)
select release_lock('q') from t
select get_lock('q',0)
prepare p2 from 'select release_lock("q")'
select is_used_lock('q') is null
execute p2
execute p2
create view v as select get_lock('vv',0) x
select is_used_lock('vv') is null
select is_free_lock('nn')
-- expect-diff: open audit finding
select embed_text('a','b')
prepare p3 from 'select is_free_lock("k")'
execute p3
select get_lock('k',0)
execute p3
select release_all_locks()
execute p3
