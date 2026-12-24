create table t3(id int, a int, b int, s varchar(10), primary key(s,id) clustered, key ib(b))
create table u3(id int primary key, b int, key ib(b))
insert into t3 values(0,1,14,'F'),(10,1,1,'F'),(3,1,8,'g '),(6,1,3,'H'),(7,1,13,'F'),(9,1,11,'b')
insert into u3 select id,b from t3
explain format='brief' select b from t3 where b<>4 order by b desc limit 2,1
select b from t3 where b<>4 order by b desc limit 2,1
select b from t3 where b<>4 order by b desc limit 3
select b from t3 where b<>4 order by b desc limit 1,2
select b from t3 where b<>4 order by b limit 2,1
select b from t3 where b<>4 order by b limit 4,1
select b from u3 where b<>4 order by b desc limit 2,1
select b from u3 where b<>4 order by b limit 4,1
select b from u3 where b>0 order by b desc limit 2,1
select b from u3 where b in (3,8,11,13) order by b desc limit 2,1
select id from u3 where id<>4 order by id desc limit 2,1
select id from u3 where id>0 order by id desc limit 2,1
select id from u3 where id in (3,7,9,10) order by id desc limit 2,1
select * from u3 use index(ib) where b<>4 order by b desc limit 2,1
