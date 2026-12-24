create table t(id int, b varchar(10) collate utf8mb4_general_ci, c varchar(10), e enum('a','B') collate utf8mb4_general_ci, i int, d decimal(5,2), dt datetime)
insert into t values(1,'a','a','a',1,1.00,'2020-01-01'),(2,'B','b','B',2,2,'2020-01-02'),(3,null,null,null,null,null,null)
select id from t where b in ('ä') and b='a'
select id from t where b in ('ä','x') and b='a'
select id from t where b='ä' and b='a'
select id from t where b in ('ä') and b=x'61'
select id from t where (b in ('ä') and b=x'61') or id=3
select id from t where (b='A' and b=x'61') or id=3
select id from t where (b='A' and b='a') or id=3
select id from t where (b in ('A','x') and b='a') or id=3
select id from t where (b in ('A','x') and b='a')
select id from t where b in ('A','x') and b in ('a','X')
select id from t where b!='A' and b in ('a','b')
select id from t where (b!='A' and b in ('a','b')) or id=3
select id from t where b='a' and b!='A'
select id from t where b='a' and b!='ab'
select id from t where b='A' and b in ('a','b') and id=1
select id from t where e='A' and e in ('a','b')
select id from t where e='A' and e='a'
select id from t where e='A' and e=1
select id from t where d='1.0' and d=1
select id from t where d='1.0' and d=1.00
select id from t where d=1.0 and d=1.000
select id from t where d in (1.0,3) and d=1.000
select id from t where d in (1.0,3) and d!=1.000
select id from t where dt='2020-01-01' and dt='2020-01-01 00:00:00'
select id from t where dt=20200101 and dt='2020-01-01 00:00:00'
select id from t where dt in (20200101,'2021-01-01') and dt='2020-01-01 00:00:00'
select id from t where i='1' and i=1
select id from t where i='1a' and i=1
select id from t where i=1.0 and i=1
select id from t where i=true and i=1
select id from t where c='a' and c='a '
select id from t where c in ('a','x') and c='a '
select id from t where c='a ' and c!='a'
select id from t where (c='a' and c='a ') or id=3
select a.id from t a join t b on a.b=b.b and a.b='A' and b.b='a'
select a.id from t a join t b on a.b=b.b where a.b='A' and b.b='a'
select a.id from t a left join t b on a.b=b.b and b.b='A' and a.b='a'
