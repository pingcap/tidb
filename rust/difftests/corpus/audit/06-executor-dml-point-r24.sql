create table t1(id int primary key, a int, b int, s varchar(10) collate utf8mb4_general_ci, key ia(a), key ib(b), unique key us(s), key iab(a,b))
create table t2(id bigint unsigned primary key, a int, b int, s varchar(10), key ia(a), key ib(b), unique key us(s), key iab(b,a))
create table t3(id int, a int, b int, s varchar(10) collate utf8mb4_general_ci, primary key(s,id) clustered, key ia(a), key ib(b), unique key us(id))
create table t4(id int, a int, b int, s varchar(10), primary key(id) nonclustered, key ia(a), key ib(b), key us(s))
create table t5(id int primary key, a int, b int, s varchar(10), key ia(a), key ib(b), key us(s)) partition by range(id) (partition p0 values less than (5), partition p1 values less than (10), partition p2 values less than maxvalue)
create table t6(id int, a int, b int, s varchar(10), key ia(a), key ib(b), unique key us(id) global) partition by hash(a) partitions 3
create table t7(id int primary key, a int, b int, s varchar(10), v int as (a+b) virtual, w int as (a*2) stored, key ia(a), key ib(v), key us(w))
update t1 set id=id+20 where (id between 4 and 18 and s like 'b%')
update t1 set id=id+1 where b=13
delete /*+ use_index(t1,us) */ from t1 where ((a>13 and a is null) or (a is null or a<>4))
insert into t1(id,a,b,s) values (13,9,11,'F'),(11,0,0,'k'),(10,13,13,'v')
update ignore t2 set id=id+1 where a is null order by id desc limit 4
insert into t2(id,a,b,s) values (8,13,1,'a') on duplicate key update a=b , id=id+1
insert into t2(id,a,b,s) values (8,13,11,'r'),(11,9,11,'t') on duplicate key update a=a+1 , id=id+1
delete /*+ use_index(t2,ia) */ from t2 where a<>1
insert into t3(id,a,b,s) values (0,1,14,'F')
insert into t3(id,a,b,s) values (9,2,11,'b'),(3,3,8,'g ')
update ignore t3 set id=id+1 where (a=7 or (a<=4 and s is null))
replace into t3(id,a,b,s) values (6,11,3,'H')
update t4 set a=null where a in (3,4,9)
insert into t4(id,a,b,s) values (7,12,9,'g '),(7,8,14,'l'),(17,8,14,'a') on duplicate key update a=values(b) , id=id+1
insert into t4(id,a,b,s) values (9,13,6,null),(7,9,10,'v'),(16,11,9,'b') on duplicate key update a=a+1 , id=id+1
insert ignore into t4(id,a,b,s) values (11,14,13,'l'),(18,12,6,'B'),(3,4,0,'a'),(9,4,9,'n')
update t5 set id=id+20 where (s in ('a','b','cc') or b<>4)
insert into t5(id,a,b,s) values (0,12,11,'b'),(7,14,13,'a') on duplicate key update a=values(b), s=null
update t5 set a=null where b is null
delete  from t5 where ((b between 0 and 14 or s in ('a','b','cc')) and id in (1,8,16)) order by id limit 3
insert into t6(id,a,b,s) values (14,8,4,''),(18,5,4,'a'),(11,3,11,'u') on duplicate key update a=b, s=null
insert into t6(id,a,b,s) values (5,9,4,'g '),(13,14,5,'q'),(3,6,12,'p')
insert into t6(id,a,b,s) values (6,14,6,'e'),(8,12,3,'m'),(18,7,9,'p')
insert into t6(id,a,b,s) values (3,7,2,'t'),(0,3,10,'t'),(18,9,12,'D')
replace into t7(id,a,b,s) values (5,12,1,'H'),(4,10,7,'b')
insert into t7(id,a,b,s) values (13,9,8,'D')
insert into t7(id,a,b,s) values (3,12,11,'F'),(12,14,6,'w'),(5,3,9,'l') on duplicate key update a=a+1, s=null
insert into t7(id,a,b,s) values (8,12,12,'m'),(15,12,2,'H'),(11,7,3,'p')
select /*+ merge_join(x,y) */ x.id,y.id from t4 x join t7 y on x.a=y.a where x.a<10
select /*+ inl_join(y) */ x.id,y.id from t7 x left join t1 y on x.a=y.b where x.a<6
select /*+ use_index(t1) */ s from t1 where a between 2 and 9 order by s desc limit 2,1
delete /*+ use_index_merge(t4) */ from t4 where (a>7 or b is null)
select row_count()
select /*+ ignore_index(t2,ib) */ * from t2 where ((a=13 or b<=3) and b between 2 and 12) for update
select /*+ ignore_index(t4,ia) */ a,count(*) from t4 where id=6 group by a
insert into t3(id,a,b,s) values (4,1,3,'D'),(0,9,5,'B'),(15,3,1,'')
select row_count()
select /*+ use_index(t2,ib) */ id from t2 where ((s like 'b%' and a<=1) or a in (4,13,0)) order by id desc limit 1,1
select /*+ use_index_merge(t6) */ a,count(*) from t6 where (id is null and s>'a') group by a
begin
insert into t7(id,a,b,s) values (10,8,10,'w'),(3,10,4,'w')
select row_count()
select /*+ order_index(t4,ia) */ * from t4 where ((b<=2 or b is null) and (a<=2 or a<=1))
select /*+ order_index(t6,ia) */ * from t6 where id<=12
delete  from t5 where a is null order by id limit 1
select row_count()
select /*+ use_index_merge(t5,ia,ib) */ * from t5 where s like 'c%'
delete /*+ use_index(t6,ia) */ from t6 where b=11
select row_count()
select /*+ use_index_merge(t6) */ a,count(*) from t6 where (b=8 or (a>4 and b is null)) group by a
select /*+ ignore_index(t7,ib) */ * from t7 where (b between 7 and 17 or b between 5 and 11) for update
rollback
select /*+ use_index(t2,ia) */ id from t2 where (b>0 and (id<>7 and s like 'a%')) order by id limit 1,3
insert into t6(id,a,b,s) values (3,8,4,'a')
select row_count()
select /*+ ignore_index(t3,ib) */ b from t3 where b<=14 order by b desc limit 2,5
select /*+ no_order_index(t6,ib) */ * from t6 where ((a<>0 or s like 'd%') and b between 3 and 10)
select /*+ use_index(t2,ia) */ * from t2 where ((s is null or b=13) or b<>5)
select /*+ use_index_merge(t5,ia,ib) */ * from t5 where (a=11 and (id is null or id>3))
select  * from t7 where (s='e' or (b is null or b=12))
select /*+ use_index(t6,ia) */ count(*),sum(a),min(b),max(b),max(s) from t6 where id<=6
select /*+ ignore_index(t2,us) */ id from t2 where (a<=14 or a<=9) order by id desc limit 3
select /*+ use_index(t7) */ id from t7 where b>9 order by id limit 2,4
select  x.id,y.id from t3 x join t2 y on x.a=y.b where x.id<2
begin
select  * from t2 where a>7 for update
select /*+ order_index(t3,ib) */ * from t3 where ((b<=0 and b>0) or a in (1,6,9))
select /*+ ignore_index(t3,ib) */ a,count(*) from t3 where ((s is null and s in ('a','b','cc')) or (a is null or a in (9,7,13))) group by a
select /*+ use_index_merge(t5) */ s from t5 where (a is null and (a between 6 and 13 and b>11)) order by s limit 1,2
select /*+ use_index(t7,us) */ * from t7 where s like 'b%'
insert into t2(id,a,b,s) values (9,9,1,'m')
select row_count()
insert into t6(id,a,b,s) values (5,10,10,'m'),(15,3,8,null)
select row_count()
select /*+ use_index_merge(t5,ia,ib) */ a,count(*) from t5 where (a>11 and (a between 2 and 13 and a in (14,7,11))) group by a
select  a,count(*) from t2 where id is null group by a
select id,(select count(*) from t3 z where z.a=y.a and z.b>7) from t3 y where a>3
update t6 set s='g ' where (b<=12 or (a in (6,13,13) and id in (8,5,12)))
select row_count()
select /*+ use_index_merge(t4,ia,ib) */ * from t4 where (id=3 or a>14)
select /*+ use_index(t4,us) */ * from t4 where ((a<>5 and id in (10,11,2)) or (b<>6 or b<>1))
select /*+ hash_join(x,y) */ x.id,y.id from t5 x left join t3 y on x.a=y.b where x.b<2
select id,(select count(*) from t7 z where z.a=y.a and z.b>4) from t7 y where b>3
select /*+ ignore_index(t7,us) */ a,id from t7 where (id<=14 and (id<=6 or b in (1,13,15)))
select /*+ use_index(t5,ia) */ b from t5 where b between 1 and 8 order by b limit 3
select /*+ no_order_index(t3,us) */ a,b from t3 where b=2 for update
select id,(select count(*) from t5 z where z.a=y.a and z.b>2) from t5 y where b>3
select /*+ no_order_index(t7,ia) */ * from t7 where (b<=4 and (a in (10,2,13) or b>1)) for update
select /*+ use_index(t7,ia) */ a,count(*) from t7 where (a<=0 and (b<>14 or id<>10)) group by a
select /*+ use_index(t2,us) */ * from t2 where (b=14 or (id is null and a between 7 and 11))
select id,(select count(*) from t4 z where z.a=y.a and z.b>6) from t4 y where a>3
select /*+ use_index_merge(t4) */ * from t4 where s like 'b%' for update
update ignore t6 set id=id+1 where a=1
select row_count()
select /*+ use_index(t1,ia) */ a from t1 where s='g ' order by a desc limit 4
select id,(select count(*) from t7 z where z.a=y.a and z.b>5) from t7 y where b>3
insert ignore into t3(id,a,b,s) values (7,14,13,'F'),(10,7,1,'F')
select row_count()
select /*+ order_index(t3,ib) */ s from t3 where (s>'b' or (b<>8 or b in (8,12,16))) order by s desc limit 2,1
select /*+ hash_join(x,y) */ x.id,y.id from t7 x join t4 y on x.a=y.id where x.b<9
select /*+ inl_hash_join(y) */ x.id,y.id from t7 x left join t6 y on x.a=y.b where x.b<8
select /*+ use_index_merge(t7) */ a,count(*) from t7 where (b in (0,7,17) or b is null) group by a
select id,s,b from t3 order by b desc
-- expect-diff: open audit finding
select  b from t3 where b<>4 order by b desc limit 2,1
