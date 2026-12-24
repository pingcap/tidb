create table t(a int, s varchar(10) collate utf8mb4_general_ci, c decimal(10,2), d datetime, e enum('x','y'), f float, ch char(5), dt date, y year, tm time, bi bigint unsigned, bt bit(8), dbl double, bin5 binary(5), j json)
insert into t values(1,'a',1,'2020-01-01',1,1.1,'a','2020-01-01',2020,'10:00:00',1,1,1.1,'a','1'),(2,'A',1.5,'2020-01-02',2,1.5,'b ','2020-01-02',2021,'11:00:00',2,2,1.5,'b','2')
select a from t where s='a' and s='A'
select a from t where s='a' and s='A '
select a from t where s='a' and s='á'
select a from t where c=1 and concat(c,'')='1.00'
select a from t where c=1 and c=1.0
select a from t where c=1 and c='1'
select a from t where c=1 and length(c)=4
select a from t where c='1' and length(c)=4
select a from t where a='1' and length(a)=1
select a from t where a=1.0 and length(a)=1
select a from t where a=1.0 and concat(a,'x')='1x'
select a from t where a='01' and concat(a,'x')='1x'
select a from t where d='2020-01-01' and length(d)=19
select a from t where d='2020-01-01' and concat(d,'')='2020-01-01 00:00:00'
select a from t where d='20200101' and concat(d,'')='2020-01-01 00:00:00'
select a from t where dt='2020-01-01 00:00:00' and concat(dt,'')='2020-01-01'
select a from t where dt='20200101' and length(dt)=10
select a from t where dt='20200101' and dt='2020-01-01'
select a from t where y=20 and y=2020
select a from t where y='20' and length(y)=4
select a from t where tm='100000' and length(tm)=8
select a from t where tm=100000 and tm='10:00:00'
select a from t where f=1.5 and concat(f,'')='1.5'
select a from t where f=1.1 and concat(f,'')='1.1'
select a from t where dbl=1.1 and dbl='1.1'
select a from t where e='x' and e=1
select a from t where e='x' and length(e)=1
select a from t where bt=1 and bt=b'1'
select a from t where bt=1 and hex(bt)='1'
select a from t where ch='a ' and length(ch)=1
select a from t where ch='a ' and ch='a'
select a from t where s='a ' and length(s)=1
select a from t where s='a' and hex(s)='41'
select a from t where s='A' and hex(s)='41'
select a from t where s='A' and hex(s)='61'
select a from t where s='A' and s like 'a'
select a from t where s='a' and s like 'a_'
select a from t where s='a' and binary s='A'
select a from t where s='a' and s <> 'A'
select a from t where s='a' and s in ('A','b')
select a from t where s='a' and s between 'A' and 'A'
select a, length(c) from t where c=1 group by a, length(c)
select a from t where bin5='a' and length(bin5)=5
select a from t where bi=1 and bi-2 > 0
select a from t where a=1 and a-2 < 0
select a from t where j=1 and json_type(j)='INTEGER'
select a from t where j='1' and json_type(j)='INTEGER'
select a from t where a=1 and a is null
select a from t where a=1 and a=null
select a from t where dbl=1 and dbl=1.1
select x.a from t x left join t y on x.s=y.s and x.s='a' and x.s='A'
select x.a,y.a from t x left join t y on x.s=y.s where x.s='a' and x.s='A'
select x.a,y.a from t x left join t y on concat(x.c,'')='1.00' and y.a=1 where x.c=1
select x.a,y.a from t x join t y on concat(x.c,'')='1.00' and y.a=1 where x.c=1
select x.a,y.a from t x left join t y on x.c=y.c where x.c=1
select x.a,y.a from t x left join t y on concat(x.dt,'')='2020-01-01' and y.a=1 where x.dt='20200101'
