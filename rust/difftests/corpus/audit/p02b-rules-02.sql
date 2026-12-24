create table t(a int, s varchar(10))
insert into t values(1,'b'),(2,'b '),(3,'bb')
select x.a,y.a from t x join t y on x.s=y.s where y.s like '_'
