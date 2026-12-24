create table t(a int, s varchar(10) collate utf8mb4_general_ci)
create table b(a int, s varchar(10) collate utf8mb4_bin)
insert into t values(1,'b'),(2,'B '),(3,'b '),(4,'bb')
insert into b values(1,'b'),(3,'b '),(4,'bb')
select x.a,y.a from t x join t y on x.s=y.s where y.s like '_'
select x.a,y.a from b x join b y on x.s=y.s where y.s like '_'
select x.a,y.a from t x join t y on x.s=y.s where y.s like 'b'
select x.a,y.a from t x join t y on x.s=y.s where length(y.s)=1
select x.a,y.a from t x join t y on x.s=y.s where concat(y.s,'x')='bx'
select x.a,y.a from t x join t y on x.s=y.s where y.s not like '_'
select x.a,y.a from t x join t y on x.s=y.s where y.s regexp '^.$'
select x.a,y.a from t x join t y on x.s=y.s where hex(y.s)='62'
select x.a,y.a from t x join t y on x.s=y.s where y.s in ('b')
select x.a,y.a from t x join t y on x.s=y.s where y.s = binary 'b'
select x.a,y.a from t x left join t y on x.s=y.s and y.s like '_'
select x.a,y.a from t x left join t y on x.s=y.s and x.s like '_'
select x.a,y.a from t x, t y where x.s=y.s and y.s like '_'
select x.a from t x where exists(select 1 from t y where x.s=y.s and y.s like '_')
select x.a from t x where x.s in (select s from t y where y.s like '_')
explain format='brief' select x.a,y.a from t x join t y on x.s=y.s where y.s like '_'
