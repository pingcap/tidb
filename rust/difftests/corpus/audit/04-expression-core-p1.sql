create table t(id int primary key, a varchar(10) collate utf8mb4_general_ci, b varchar(10) collate utf8mb4_bin, c varchar(10) collate utf8mb4_unicode_ci, d varchar(10) collate utf8mb4_0900_ai_ci, e varchar(10) collate utf8mb4_0900_bin, f varbinary(10))
insert into t values (1,'A','a','A','A','a','a'),(2,'b','B','b','b','b','b')
select id from t where a='A' and a='a'
select id from t where a='a ' and a='a'
select id from t where b='a ' and b='a'
select id from t where c='ä' and c='a'
select id from t where d='ä' and d='a'
select id from t where d='a ' and d='a'
select id from t where e='a ' and e='a'
select id from t where a in ('A') and a in ('a')
select id from t where a='A' and a='a' and b='a'
select id from t where (a='A' and a='a') or id=2
select t1.id,t2.id from t t1 join t t2 on t1.a='A' and t1.a='a'
select t1.id,t2.id from t t1 left join t t2 on t1.a='A' and t1.a='a' where t1.id=1
select t1.id,t2.id from t t1 left join t t2 on t1.id=t2.id where t1.a='A' and t1.a='a'
select t1.id,t2.id from t t1 left join t t2 on t1.b='a' and t1.b='a ' and t1.id=t2.id
update t set b='z' where a='A' and a='a'
select id,b from t
delete from t where a='A' and a='a'
select id from t
create table n(id int primary key, d decimal(10,4), f float, db double, dt datetime(3), dd date, y year, c char(5), vc varchar(5), i int, u bigint unsigned, bi bit(8), tm time(2), ts timestamp(6))
insert into n values (1,1,1.1,1.1,'2020-01-01','2020-01-01',2020,'ab','ab',1,1,1,'10:00:00','2020-01-01')
select id from n where d=1 and length(d)=6
select id from n where d=1 and concat(d,'')='1.0000'
select id from n where d=1.0 and cast(d as char)='1.0000'
select id from n where d='1' and cast(d as char)='1.0000'
select id from n where d=1e0 and cast(d as char)='1.0000'
select id from n where i=1.0 and cast(i as char)='1'
select id from n where i=1.0 and concat(i)='1'
select id from n where i='1' and concat(i)='1'
select id from n where i='1.0' and length(i)=1
select id from n where i=1e0 and concat(i)='1'
select id from n where u=1.0 and concat(u)='1'
select id from n where f=1.1 and concat(f)='1.1'
select id from n where db=1.10 and concat(db)='1.1'
select id from n where db=1.10 and length(db)=3
select id from n where dt='2020-01-01' and concat(dt)='2020-01-01 00:00:00.000'
select id from n where dt='2020-01-01' and length(dt)=23
select id from n where dt=20200101 and length(dt)=23
select id from n where dt=date'2020-01-01' and length(dt)=23
select id from n where dt=timestamp'2020-01-01 00:00:00' and length(dt)=23
select id from n where dd='2020-01-01' and length(dd)=10
select id from n where dd=timestamp'2020-01-01 00:00:00' and length(dd)=10
select id from n where dd=20200101 and length(dd)=10
select id from n where y=20 and concat(y)='2020'
select id from n where y='20' and concat(y)='2020'
select id from n where y=2020.0 and concat(y)='2020'
select id from n where tm='10:00' and length(tm)=11
select id from n where tm=100000 and length(tm)=11
select id from n where tm=time'10:00:00' and length(tm)=11
select id from n where ts='2020-01-01' and length(ts)=26
select id from n where ts=timestamp'2020-01-01 00:00:00' and length(ts)=26
select id from n where c='ab ' and length(c)=2
select id from n where vc='ab ' and length(vc)=2
select id from n where vc='ab ' and char_length(vc)=2
select id from n where vc='ab ' and concat(vc,'x')='abx'
select id from n where vc='ab ' and hex(vc)='6162'
select id from n where vc='ab ' and md5(vc)=md5('ab')
select id from n where vc='ab ' and vc like 'ab'
select id from n where vc='ab ' and reverse(vc)='ba'
select id from n where bi=1 and length(bi)=1
select id from n where bi=1 and hex(bi)='1'
select id from n where d=1 and d/3=0.33333333
select d/3 from n where d=1
select id from n where i=1 and i/3=0.3333
select n.id,n2.id from n join n n2 on n.d=n2.id where n.d=1 and concat(n.d)='1.0000'
select n.id,n2.id from n left join n n2 on concat(n.d)='1.0000' where n.d=1
select n.id,n2.id from n left join n n2 on n.d=1 and concat(n.d)='1.0000'
select n.id,n2.id from n left join n n2 on concat(n.dt)='2020-01-01 00:00:00.000' where n.dt='2020-01-01'
create table p(id int, a varchar(10), b varchar(10))
insert into p values (1,'a ','a'),(2,'a','a '),(3,'ab','ab')
select id from p where a=b and a like 'a_'
select id from p where a=b and b like 'a_'
select id from p where a=b and a like 'a'
select id from p where a=b and not (a like 'a')
select id from p where a=b and length(a)=2
select id from p where a=b and hex(a)='6120'
select p1.id,p2.id from p p1 join p p2 on p1.a=p2.b where p1.a like 'a_'
select p1.id,p2.id from p p1 left join p p2 on p1.a=p2.b where p1.a like 'a_'
select p1.id,p2.id from p p1 left join p p2 on p1.a=p2.b and p1.a like 'a_'
select id from p where a=b and a ilike 'a_'
select id from p where a=b and a regexp '^a.$'
select id from p where a=b and a in (select p2.a from p p2 where p2.a like 'a_')
