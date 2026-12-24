create table t(c0 int, c1 varchar(10))
insert into t values(1,'x'),(2,'y')
select count(*) from (select max(c0) as m from t) d where inet_aton('')
select * from (select max(c0) as m from t) d where 0
select * from (select max(c0) as m from t) d where inet_aton('') is not null
select max(c0) from t having inet_aton('')
select max(c0) from t having 1=0
select count(*) from t having null
select * from (select count(*) c from t) d where @x is not null
set @x=null
select * from (select count(*) c from t) d where @x
select * from (select count(*) c from t) d where @x=1
select * from (select count(*) c from t) d where get_lock('a',0)=5
select * from (select count(*) c from t) d where database()='zz'
prepare s from 'select * from (select count(*) c from t) d where ?'
set @z=0
execute s using @z
prepare s2 from 'select * from (select count(*) c from t) d where ?=1'
execute s2 using @z
select c0,(select count(*) from t t2 having t.c0>1) from t
select * from t where c0 in (select count(*) from t t2 having t.c0>5)
create table e(a int)
select 'x' from (select count(*) c from e) d where inet_aton('')
insert into e select 7 from (select max(c0) m from t) d where inet_aton('')
select * from e
