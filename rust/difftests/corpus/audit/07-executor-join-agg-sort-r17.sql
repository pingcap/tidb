create table t1(id int primary key, u bigint unsigned, c varchar(10))
create table t2(id int primary key, u bigint unsigned, s varchar(10))
insert into t1 values (1,null,'a'),(2,null,'A'),(3,3,'A'),(4,null,'zz'),(5,3,'zz')
insert into t2 values (1,1,'A'),(2,null,'A'),(3,18446744073709551615,'A'),(4,5,'b')
select x.id, x.u < all(select /*+ no_decorrelate() */ y.u from t2 y where x.c=y.s) from t1 x
select x.id, (select /*+ no_decorrelate() */ count(*) from t2 y where x.c=y.s) from t1 x
select x.id, x.u < all(select y.u from t2 y where x.c=y.s) from t1 x
select id, u<1 and null, (u<1 and null) or null, (u<1 and null) or (0 or null), (u<1 and if(1,null,1)) or ((id=0) or if(isnull(u),null,0)) from t1
