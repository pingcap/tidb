create table t(id int primary key, a int, b int, d varchar(10), key ib(b), key id1(d))
insert into t values (1,1,1,'a'),(2,2,2,'a'),(3,3,30,'a'),(4,4,4,'b'),(5,5,50,'b'),(6,6,6,'c')
prepare s from "select id,b,d from t x where (x.b < ? or (x.d = ? and x.b <= ?)) and x.d = ?"
set @p0=2,@p1='b',@p2=100,@p3='a'
execute s using @p0,@p1,@p2,@p3
set @p0=2,@p1='a',@p2=100,@p3='a'
execute s using @p0,@p1,@p2,@p3
set @p0=2,@p1='b',@p2=100,@p3='b'
execute s using @p0,@p1,@p2,@p3
prepare s from "select id,b,d from t x where (x.a < ? or (x.b = ? and x.a <= ?)) and x.b = ?"
set @p0=2,@p1=5,@p2=100,@p3=4
execute s using @p0,@p1,@p2,@p3
set @p0=2,@p1=4,@p2=100,@p3=4
execute s using @p0,@p1,@p2,@p3
prepare s from "select /*+ inl_join(y) */ x.id,y.id from t x left join t y on x.b=y.b and (x.a = ? or y.a > ?) where x.a = ?"
set @p0=2,@p1=1,@p2=3
execute s using @p0,@p1,@p2
set @p0=1,@p1=100,@p2=1
execute s using @p0,@p1,@p2
prepare s from "select id from t x where x.d in (?,?,'A') and x.d = ? and x.b in (?,?)"
set @p0='b',@p1='c',@p2='b',@p3=4,@p4=50
execute s using @p0,@p1,@p2,@p3,@p4
set @p0='c',@p1='c',@p2='b',@p3=4,@p4=50
execute s using @p0,@p1,@p2,@p3,@p4
set @p0='a',@p1='a',@p2='a',@p3=1,@p4=2
execute s using @p0,@p1,@p2,@p3,@p4
