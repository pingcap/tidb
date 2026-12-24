create table t(a int, b int, c varchar(5))
insert into t values(1,2,'a'),(1,3,'b'),(2,2,'c'),(null,2,'d'),(1,null,'e')
select (1,2)!=(1,3), (1,2)<>(1,2), (1,2)!=(3,4), (1,null)!=(1,2), (1,null)!=(2,2)
select c from t where (a,b)!=(1,2) order by c
select c from t where (a,b)<>(1,2) order by c
select c,(a,b)!=(1,2) x from t order by c
select c from t where not (a,b)=(1,2) order by c
select c from t where not (a,b)!=(1,2) order by c
select c from t where (a,b)<=>(1,null) order by c
select c from t where not (a,b)<=>(1,null) order by c
select c from t where (a,b)!=(select 1,2) order by c
select c from t where (a,b)>(1,2) order by c
select c from t where (a,b)>=(1,2) order by c
select c from t where (a,b)<=(1,2) order by c
select t1.c,t2.c from t t1 join t t2 on (t1.a,t1.b)!=(t2.a,t2.b) order by 1,2
select ((1,2),3)!=((1,2),4), ((1,2),3)=((1,2),3)
update t set c='zz' where (a,b)!=(1,2)
select * from t order by a,b
prepare s from 'select c from t where (a,b)!=(?,?) order by c'
set @a=1,@b=2
execute s using @a,@b
delete from t where (a,b)!=(1,2)
select * from t order by a,b
