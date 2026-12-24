create table t(id int primary key, j json, s varchar(10), i int)
insert into t values (1,'"a"','a',1),(2,'1','1',1),(3,'"b"','"b"',2),(4,'{"a":1}','{"a":1}',5),(5,'[1]','x',3)
explain format='brief' select j between s and 'q' from t
select id,j between s and 'q' from t
select id,j between 'a' and 'q' from t
select id,j >= 'a', j<='q' from t
select id,j between 1 and 2 from t
select id,j between cast('"a"' as json) and cast('"q"' as json) from t
select id from t where j between 'a' and 'q'
select id from t where j not between 'a' and 'q'
select id from t where 'b' between j and 'q'
select id from t where s between j and j
select id,'b' between j and 'q' from t
select id from t where j between '1' and 5
select id from t where i between j and 9
select id from t where j in ('a',1)
select id from t where j in (s,1)
select id from t where j='a' or j='1'
select id from t where j between null and 'q'
explain format='brief' select id from t where j between 'a' and 'q'
select id, greatest(j,'b'), least(j,'b') from t
