create table t(id int primary key, a varchar(10) collate utf8mb4_general_ci, b varchar(10) collate utf8mb4_bin)
insert into t values (1,'A','a'),(2,'b','B')
explain format='brief' select id from t where a in ('A') and a in ('a')
select id from t where a in ('A','x') and a in ('a','y')
explain format='brief' select id from t where a in ('A','x') and a in ('a','y')
select id from t where a in ('A') and a = 'a'
select id from t where a in ('A','c') and a <> 'x'
select id from t where a in ('A','c') and a <> 'a'
select id from t where a in ('A','c') and a in ('a','c')
select id from t where a <> 'a' and a in ('A','b')
select id from t where b in ('a ','c') and b in ('a','c')
select id from t where b in ('a ') and b in ('a')
select id from t where b in ('a ','c') and b <> 'a'
set collation_connection='utf8mb4_general_ci'
select id from t where a='A' and a='a'
select id from t where a in ('A') and a in ('a')
select id from t where a in ('A','c') and a in ('a','d')
select id from t where a in ('A','c') and a <> 'a'
select id from t where a > 'A' and a < 'a'
select id from t where a >= 'A' and a <= 'a'
select id from t where a >= 'A' and a = 'a'
select id from t where (a='A' or a='B') and (a='a' or a='b')
set collation_connection='utf8mb4_bin'
update t set b='z' where b='a' and b='a '
select id,b from t
delete from t where b in ('z') and b='z '
select id,b from t
create table s(id int primary key, a varchar(10), key(a))
insert into s values(1,'a'),(2,'b')
select id from s where a in ('a','c') and a in ('a ','d')
select id from s where a in ('a ','c') and a <> 'a'
select id from s where a='a' and a<>'a '
select id from s where a>='a' and a<='a '
select id from s where a>='a ' and a<='a'
select id from s where a>='a ' and a='a'
select id from s where a between 'a ' and 'a'
