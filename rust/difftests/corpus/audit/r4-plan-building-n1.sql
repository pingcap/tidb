create table t(id int primary key, a int, b int, c varchar(10), key ia(a), key iab(a,b))
insert into t values (1,1,2,'a'),(2,1,3,'b'),(3,2,4,'c'),(4,2,1,'a'),(5,3,1,'d')
explain format='brief' select table_name from information_schema.columns where column_name in ('a','b') limit 5
explain format='brief' select * from information_schema.statistics where table_schema='X' or table_name='t'
select a, id, a from (select id, a, a as x from t) q order by id
select a+1, a, x from (select id, a, a as x from t) q order by id limit 2
select a, b from t use index(iab) where a=1 order by b limit 1
select a from t order by b, id limit 2
select * from (select a,b from t order by b limit 3) x order by a,b
select b from (select a,b from t limit 3) x order by b
select id from t where a+b>3 order by c desc, id limit 3
