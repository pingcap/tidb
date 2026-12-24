create table t(id int primary key, e enum('ab','b'), st set('a','b'),s varchar(10))
insert into t values (1,'ab','a,b','xyz')
select mask_full(s), mask_null(s), mask_partial(s,1,1,'*') from t
select mask_full('abc') from t
select mask_partial(e,1,1,'*') from t
select mask_null(e) from t
select mask_full(st) from t
select mask_full(e) from t
select 1
