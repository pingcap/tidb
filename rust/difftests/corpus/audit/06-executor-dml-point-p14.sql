create table t(id int primary key,u int unique,a int,v varchar(10),d datetime,e enum('x','y'),key(a),key(d))
insert into t values(1,1,1,'a','2020-01-01','x'),(2,2,null,'b',null,'y'),(3,null,3,'c','2021-01-01','x')
prepare s1 from 'select id from t where id=?'
set @a='abc'
execute s1 using @a
-- expect-diff: open audit finding
show warnings
set @a='1x'
execute s1 using @a
-- expect-diff: open audit finding
show warnings
execute s1 using @a
-- expect-diff: open audit finding
show warnings
prepare s2 from 'select id from t where u=?'
execute s2 using @a
-- expect-diff: open audit finding
show warnings
prepare s3 from 'select id from t where a=?'
execute s3 using @a
show warnings
prepare s4 from 'select id from t where id in (?,?)'
set @b='2y'
execute s4 using @a,@b
-- expect-diff: open audit finding
show warnings
prepare s5 from 'select id from t where d=?'
execute s5 using @a
-- expect-diff: open audit finding
show warnings
set @a='2020-01-01x'
-- expect-diff: open audit finding
execute s5 using @a
-- expect-diff: open audit finding
show warnings
prepare s6 from 'select id from t where d>?'
-- expect-diff: open audit finding
execute s6 using @a
-- expect-diff: open audit finding
show warnings
prepare s7 from 'update t set v=1 where id=?'
set @a='1x'
execute s7 using @a
show warnings
prepare s8 from 'delete from t where id=?'
execute s8 using @a
prepare s9 from 'select id from t where a>?'
execute s9 using @a
show warnings
prepare s10 from 'select id from t where e=?'
set @a='zz'
execute s10 using @a
show warnings
select id from t where id='1x'
show warnings
select id from t where u='1x'
show warnings
select id from t where id='abc'
show warnings
select id from t where id in ('1x','2y')
show warnings
select id from t where a='1x'
show warnings
select id from t where d='1x'
show warnings
update t set v=2 where id='1x'
show warnings
insert into t(id) values(?)
prepare s11 from 'insert into t(id,a) values(?,?)'
set @a='7x',@b='8.6'
execute s11 using @a,@b
set @a='7'
execute s11 using @a,@b
show warnings
select * from t
prepare s12 from 'insert ignore into t(id,a) values(?,?)'
set @a='8x',@b='z'
execute s12 using @a,@b
show warnings
execute s12 using @a,@b
show warnings
