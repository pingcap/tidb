create table d(id int, v int, y int)
insert into d values(1,1,1)
select v,any_value(y)+1 from d group by v
select v,any_value(y) is null from d group by v
select v,abs(any_value(y)) from d group by v
select v from d group by v order by any_value(y)+1
select v,any_value(y) from d group by v
select v,(any_value(y)) from d group by v
select v,+any_value(y) from d group by v
select v from d group by v order by any_value(y)
select v from d group by v having any_value(y)+1>0
select v,any_value(y)+1 from d
select v,any_value(y)+sum(y) from d group by v
select v,any_value(y+1)+v from d group by v
select any_value(y)+1 from d
select any_value(y)+count(*) from d
select any_value(y)+1, count(*) from d
select v,grouping(v)+1 from d group by v with rollup
select v,grouping(y) from d group by v with rollup
select count(*) from d order by any_value(y)+1
set sql_mode='STRICT_TRANS_TABLES'
create table t(id int, dt datetime, d date, ts timestamp null)
insert into t(id,dt) values(1,'2020-10-10a')
insert into t(id,d) values(2,'2020-10-10a')
insert into t(id,ts) values(3,'2020-10-10a')
insert into t(id,dt) values(4,'2020-10-10T10:11:12z')
insert into t(id,dt) values(5,'2020-10-10 10:11:12a')
insert into t(id,dt) values(6,'abc')
insert into t(id,dt) values(7,'2020-13-10')
insert into t(id,dt) values(8,'')
insert into t(id,dt) values(9,'2020-10-10 25:11:12')
insert into t(id,dt) values(10,'2020-1a-10')
insert into t(id,dt) values(11,'20201a10')
insert into t(id,dt) values(12,'2020-10-10 10:11')
insert into t(id,dt) values(13,'2020-10-10 10:1b')
insert into t(id,dt) select 14,'2020-10-10a'
insert ignore into t(id,dt) values(15,'2020-10-10a')
insert ignore into t(id,ts) values(15,'2020-10-10a')
update t set dt='2020-10-10a' where id=4
select * from t order by id
set sql_mode=''
insert into t(id,dt) values(21,'2020-10-10a')
insert into t(id,d) values(22,'2020-10-10a')
insert into t(id,ts) values(23,'2020-10-10a')
insert into t(id,dt) values(24,'abc')
insert into t(id,dt) values(25,'2020-13-10')
insert into t(id,dt) values(26,'20201a10')
update t set dt='2020-10-10a' where id=4
select * from t where id>20 order by id
set sql_mode='STRICT_TRANS_TABLES,NO_ZERO_DATE'
insert into t(id,dt) values(31,'2020-10-10a')
insert ignore into t(id,dt) values(32,'2020-10-10a')
set sql_mode=default
create table w(id int,a decimal(65,30),b decimal(65,30))
insert into w values(1,5000000000,5.5),(2,1,3),(3,99999999999999999999,7),(4,123456789012,0.5),(5,1000000000,2),(6,999999999,1000000000)
select id,a/b from w order by id
select a/b from w where id=1
select a/b from w where id=2
select a/b from w where id=3
select a/b from w where id=4
select a/b from w where id=5
select a/b from w where id=6
select b/a from w where id=6
create table wr(id int,c decimal(65,30))
insert into wr select id,a/b from w where id=1
update w set a=a/b where id=1
select * from wr
select id from w where a/b>1
select 5000000000.000000000000000000000000000000/5.500000000000000000000000000000
select a div b, a % b from w where id=1
select a/b from w where id=2 or id=1
create table t10(id int,p decimal(20,10),q decimal(20,10))
insert into t10 values(1,1,3),(2,2,3),(3,1,7),(4,5,9),(5,1,3),(6,10,11)
~select p/q,count(*) from t10 group by p/q
~select distinct p/q from t10
~select p/q from t10 union select 1.5
~select id,row_number() over (partition by p/q order by id) from t10
~select p*p*p*p,count(*) from t10 group by p*p*p*p
~select a/3,count(*) from w group by a/3
~select /*+ stream_agg() */ p/q,count(*) from t10 group by p/q
~select p/q from t10 except select 1.5
~select p/q from t10 intersect select p/q from t10
~select count(distinct p/q) from t10
~select sum(distinct p/q) from t10
~select /*+ hash_join(t1,t2) */ t1.id,t2.id from t10 t1 join t10 t2 on t1.p/t1.q=t2.p/t2.q
~select /*+ merge_join(t1,t2) */ t1.id,t2.id from t10 t1 join t10 t2 on t1.p/t1.q=t2.p/t2.q
~select id from t10 where p/q in (select p/q from t10)
~select id from t10 order by p/q
set tidb_hash_join_version=legacy
~select /*+ hash_join(t1,t2) */ t1.id,t2.id from t10 t1 join t10 t2 on t1.p/t1.q=t2.p/t2.q
set tidb_hash_join_version=optimized
select round(99999999999999999999999999999999999999999999999999999999999999999,10)
select truncate(99999999999999999999999999999999999999999999999999999999999999999,30)
create table r(a decimal(65,0),n int)
insert into r values(99999999999999999999999999999999999999999999999999999999999999999,10)
select round(a,10) from r
select round(a,16) from r
select round(a,18) from r
select round(a,20) from r
select round(a,9) from r
select round(a,n) from r
select truncate(a,n) from r
select truncate(a,10) from r
select round(a),round(a,-3) from r
select round(a,30),1 from r where a>1
select ceil(a),floor(a) from r
select cast(a as decimal(65,10)) from r
select cast('00000000000000000000000000000000000000000000000000000000000000000000000000000000000001.5' as decimal(10,3))
select cast('0000000000000000000000000000000000000000000000000000000000000000000000000000000001.5' as decimal(10,3))
select cast('99999999999999999999999999999999999999999999999999999999999999999.12345678901234567890' as decimal(65,3))
