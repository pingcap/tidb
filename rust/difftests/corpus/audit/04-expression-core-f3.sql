create table t(a int, b varchar(20), key(a))
insert into t values (1,'x'),(2,'3x'),(null,null)
select a from t where cast('a' as binary(3))
-- expect-diff: open audit finding
show warnings
select a from t where 'a '
show warnings
select a from t where ' a '
show warnings
select a from t where cast('a' as binary(3))=1
-- expect-diff: open audit finding
show warnings
select 1 from t where a = cast('a' as binary(3))
-- expect-diff: open audit finding
show warnings
select a = cast('a' as binary(3)) from t
-- expect-diff: open audit finding
show warnings
select cast('a' as binary(3))+1
-- expect-diff: open audit finding
show warnings
select a from t where a=1 and ('5x' div 2)=a
-- expect-diff: open audit finding
show warnings
select a from t where a=1 and a=('5x' div 2)
-- expect-diff: open audit finding
show warnings
select a from t where a=1 and a='5x'+0
show warnings
select a from t where a=1 and a=truncate(1.5,'1x')
-- expect-diff: open audit finding
show warnings
select a from t where a=truncate(1.5,'1x')
-- expect-diff: open audit finding
show warnings
select a from t where a=2 and 1=round(1.5,'1x')
show warnings
select a from t where b='x' and b=concat('5x' div 2,'')
-- expect-diff: open audit finding
show warnings
select a from t where a='1x'
show warnings
select a from t where a>'1x'
show warnings
select a from t where a in ('1x','2')
show warnings
select a from t where a='1x' and a=2
show warnings
select a from t where a=1 and b=1
show warnings
select a from t where a=1 or a='2x'
show warnings
select a from t where a between '1x' and '2y'
show warnings
select a from t where a+1='2x'
show warnings
select a from t where '2x'
show warnings
select a from t having '2x'
show warnings
select a from t where not '2x'
show warnings
select a from t where '2x' is true
show warnings
select a from t group by a having count(*)>'0x'
show warnings
select a from t order by a+'1x'
show warnings
select a from t limit 1
update t set a='7x' where a=1
insert into t values('8x','c')
