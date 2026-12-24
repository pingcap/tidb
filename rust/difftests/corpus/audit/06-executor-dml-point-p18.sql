create table t3(id int, a int, b int, s varchar(10), primary key(s,id) clustered, key ib(b))
create table u3(id int primary key, b int, key ib(b))
insert into t3 values(0,1,14,'F'),(3,1,8,'g '),(6,1,3,'H'),(9,1,11,'b')
insert into u3 select id,b from t3
begin
insert into t3 values(7,1,13,'F'),(10,1,1,'F')
insert into u3 values(7,13),(10,1)
explain format='brief' select b from t3 where b<>4 order by b desc limit 2,1
-- expect-diff: open audit finding
select b from t3 where b<>4 order by b desc limit 2,1
-- expect-diff: open audit finding
select b from t3 where b<>4 order by b desc limit 0,1
-- expect-diff: open audit finding
select b from t3 where b<>4 order by b desc limit 1,1
-- expect-diff: open audit finding
select b from t3 where b<>4 order by b desc limit 3,1
select b from t3 where b<>4 order by b limit 0,1
select b from t3 where b<>4 order by b limit 1,1
select b from t3 where b<>4 order by b limit 2,1
select b from t3 where b>0 order by b desc limit 2,1
select b from t3 where b>0 order by b limit 1,1
-- expect-diff: open audit finding
select b from u3 where b<>4 order by b desc limit 0,1
-- expect-diff: open audit finding
select b from u3 where b<>4 order by b desc limit 1,1
-- expect-diff: open audit finding
select b from u3 where b<>4 order by b desc limit 2,1
select b from u3 where b<>4 order by b limit 1,1
select b from u3 where b in (1,8,13) order by b desc limit 0,1
select b from u3 where b in (1,8,13) order by b desc limit 1,1
select id from u3 where id<>5 order by id desc limit 0,1
select id from u3 where id<>5 order by id desc limit 1,1
select id from u3 where id<>5 order by id desc limit 2,1
select id from u3 where id<>5 order by id limit 1,1
-- expect-diff: open audit finding
select * from u3 use index(ib) where b<>4 order by b desc limit 2,1
rollback
