create table a(id int primary key, x int, y varchar(10) collate utf8mb4_general_ci, d decimal(6,2), dt datetime, e enum('a','b','c'))
create table b(id int primary key, x bigint unsigned, y varchar(10) collate utf8mb4_general_ci, d decimal(10,4), dt date, e enum('a','b','c'))
insert into a values (1,5,'c',3.25,null,'a'),(2,1,null,1.50,'2024-01-01','a'),(3,3,'',1.50,'2024-01-01','c'),(4,1,null,1.50,'2024-01-01','b'),(5,1,'c',1.50,'2024-02-01','b'),(6,2,'A',2,'2024-02-01','c'),(7,2,null,2,'2024-01-02','b'),(8,0,'a',2,'2024-01-01','b'),(9,4,'B ',null,'2024-01-01',null),(10,6,'b',3.25,'2024-01-02',null),(11,6,'b',null,'2024-01-01','c'),(12,1,'c',2,'2024-01-02','a'),(13,5,'B ',1.5,null,'b'),(14,null,'b',0,'2024-01-01',null),(15,0,'b',1.50,'2024-02-01','c'),(16,3,null,1.50,null,'a'),(17,4,'ab',0,'2024-01-02','b'),(18,1,null,3.25,'2024-02-01','b'),(19,3,'',3.25,'2024-01-02','c'),(20,null,'ab',2,'2024-01-02','c'),(21,2,'ab',0,'2024-01-02','b'),(22,6,'c',2,'2024-01-02','b'),(23,6,'',2,'2024-02-01','a'),(24,2,'B ',1.5,'2024-02-01','c'),(25,4,'B ',3.25,'2024-02-01','a'),(26,4,'c',1.50,'2024-01-01','a'),(27,1,null,0,'2024-01-01','b'),(28,4,null,2,null,'b'),(29,6,null,2,'2024-02-01','a'),(30,4,'ab',2,'2024-01-02','c'),(31,2,'A',3.25,'2024-01-01','c'),(32,null,'c',null,null,'c'),(33,2,'ab',0,'2024-01-02','c'),(34,6,'ab',2,'2024-01-02',null),(35,2,'b',1.5,'2024-02-01','a'),(36,6,'B ',null,'2024-01-02','b'),(37,1,'',2,'2024-02-01','c'),(38,4,'a',null,'2024-01-02','b'),(39,5,'B ',3.25,'2024-01-01','b'),(40,0,'ab',0,'2024-01-02','c'),(41,5,'',0,'2024-02-01','a'),(42,3,'a',1.5,'2024-01-02','c'),(43,2,'B ',0,'2024-02-01','c'),(44,0,null,1.5,'2024-02-01','b'),(45,0,'c',1.5,'2024-01-01','a'),(46,1,'c',1.50,'2024-01-01','a'),(47,null,'ab',null,'2024-01-01','c'),(48,5,'ab',0,null,'b'),(49,5,'a',2,'2024-02-01','b'),(50,4,'A',3.25,'2024-01-02','a'),(51,6,'c',1.50,'2024-02-01','c'),(52,0,'ab',1.50,'2024-01-02','b'),(53,null,'ab',1.5,'2024-01-02','a'),(54,0,'c',1.50,'2024-02-01','a'),(55,4,'',1.50,'2024-01-02','c'),(56,6,'a',3.25,'2024-01-01','a'),(57,null,'A',null,'2024-01-02','b'),(58,null,'ab',2,'2024-01-01','c'),(59,2,'',1.50,'2024-01-01','a'),(60,5,'B ',2,'2024-01-02','a')
insert into b values (1,5,'',1.5,'2024-01-02','c'),(2,1,null,3.25,'2024-01-01','c'),(3,2,'b',0,'2024-01-01','a'),(4,5,'c',1.5,'2024-01-02','b'),(5,0,'',2,'2024-02-01',null),(6,3,null,1.50,'2024-01-02','a'),(7,null,'B ',1.5,'2024-01-01','c'),(8,1,'a',1.5,null,'a'),(9,6,'ab',null,'2024-01-02','b'),(10,1,'',0,'2024-01-01','a'),(11,0,'b',2,'2024-02-01',null),(12,0,'ab',2,null,'a'),(13,6,'b',1.5,'2024-01-02','c'),(14,null,'',1.5,'2024-02-01','a'),(15,5,'a',0,'2024-01-02',null),(16,2,'b',1.5,'2024-02-01','a'),(17,1,'B ',3.25,null,'a'),(18,2,'A',1.50,'2024-01-01','c'),(19,5,'',0,null,'a'),(20,3,'a',1.50,'2024-01-02','a'),(21,6,'a',1.5,null,'b'),(22,2,'A',1.50,'2024-02-01','a'),(23,6,'c',1.5,'2024-01-02','a'),(24,3,'a',1.5,'2024-01-02','a'),(25,6,'c',3.25,'2024-01-01','a'),(26,null,'ab',0,null,'c'),(27,3,'ab',0,'2024-02-01','c'),(28,0,'',3.25,null,'a'),(29,0,null,3.25,'2024-02-01','a'),(30,5,'a',2,'2024-02-01','c'),(31,4,'ab',null,'2024-01-02','c'),(32,0,'B ',3.25,'2024-02-01','b'),(33,6,'ab',2,'2024-01-01','b'),(34,6,'A',null,'2024-01-01','a'),(35,5,'ab',0,'2024-01-02','a'),(36,2,null,2,'2024-01-01','b'),(37,4,'B ',3.25,null,'b'),(38,0,'A',1.5,'2024-01-02','a'),(39,4,'B ',1.5,'2024-01-01',null),(40,2,'a',0,'2024-01-01','c'),(41,5,'',null,null,null),(42,2,'c',1.5,'2024-02-01','a'),(43,null,'b',1.5,'2024-01-02','a'),(44,5,'a',null,'2024-01-02','a'),(45,3,'B ',1.5,'2024-01-02','a'),(46,0,'A',1.5,'2024-01-01','b'),(47,4,'',1.5,'2024-01-01','a'),(48,1,'a',null,'2024-01-02','a'),(49,null,'',0,'2024-01-02','c'),(50,0,null,3.25,'2024-02-01','c'),(51,5,'A',null,'2024-01-02','b'),(52,3,null,1.50,'2024-01-01','a'),(53,0,'A',1.50,'2024-01-02','a'),(54,0,'',1.5,'2024-01-01','a'),(55,0,'B ',3.25,'2024-01-02','b'),(56,0,null,1.5,'2024-02-01','a'),(57,4,'c',2,null,'b'),(58,3,'B ',1.50,'2024-01-01','c'),(59,null,'A',1.5,null,'b'),(60,5,'',3.25,'2024-02-01','b')
analyze table a,b all columns
set tidb_merge_join_concurrency=4
set tidb_streamagg_concurrency=4
set tidb_window_concurrency=4
select /*+ stream_agg() */ x,count(*),sum(x),max(id) from a group by x order by x
select /*+ stream_agg() */ x,count(distinct y),sum(d) from a group by x,e order by x,2,3
select /*+ merge_join(b) */ a.id,b.id from a join b on a.x=b.x order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a join b on a.x=b.x and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.x=b.x order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.x=b.x and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.x=b.x order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.x=b.x and a.e=b.e order by a.id,b.id
select /*+ merge_join(b@s) */ a.id from a where a.x in (select /*+ qb_name(s) */ x from b where b.x>2) order by a.id
select /*+ merge_join(b@s) */ a.id from a where not exists (select /*+ qb_name(s) */ 1 from b where b.x>2 and a.x=b.x) order by a.id
select id,row_number() over(partition by x order by id) r, sum(x) over(partition by x order by id) s, lag(id) over(partition by x order by id) l from a order by id
select id,rank() over(partition by x,e order by x) r from a order by id
select /*+ stream_agg() */ y,count(*),sum(x),max(id) from a group by y order by y
select /*+ stream_agg() */ y,count(distinct y),sum(d) from a group by y,e order by y,2,3
select /*+ merge_join(b) */ a.id,b.id from a join b on a.y=b.y order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a join b on a.y=b.y and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.y=b.y order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.y=b.y and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.y=b.y order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.y=b.y and a.e=b.e order by a.id,b.id
select /*+ merge_join(b@s) */ a.id from a where a.y in (select /*+ qb_name(s) */ y from b where b.x>2) order by a.id
select /*+ merge_join(b@s) */ a.id from a where not exists (select /*+ qb_name(s) */ 1 from b where b.x>2 and a.y=b.y) order by a.id
select id,row_number() over(partition by y order by id) r, sum(x) over(partition by y order by id) s, lag(id) over(partition by y order by id) l from a order by id
select id,rank() over(partition by y,e order by x) r from a order by id
select /*+ stream_agg() */ d,count(*),sum(x),max(id) from a group by d order by d
select /*+ stream_agg() */ d,count(distinct y),sum(d) from a group by d,e order by d,2,3
select /*+ merge_join(b) */ a.id,b.id from a join b on a.d=b.d and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.d=b.d and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.d=b.d and a.e=b.e order by a.id,b.id
select /*+ merge_join(b@s) */ a.id from a where a.d in (select /*+ qb_name(s) */ d from b where b.x>2) order by a.id
select /*+ merge_join(b@s) */ a.id from a where not exists (select /*+ qb_name(s) */ 1 from b where b.x>2 and a.d=b.d) order by a.id
select id,row_number() over(partition by d order by id) r, sum(x) over(partition by d order by id) s, lag(id) over(partition by d order by id) l from a order by id
select id,rank() over(partition by d,e order by x) r from a order by id
select /*+ stream_agg() */ dt,count(*),sum(x),max(id) from a group by dt order by dt
select /*+ stream_agg() */ dt,count(distinct y),sum(d) from a group by dt,e order by dt,2,3
select /*+ merge_join(b) */ a.id,b.id from a join b on a.dt=b.dt and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a left join b on a.dt=b.dt and a.e=b.e order by a.id,b.id
select /*+ merge_join(b) */ a.id,b.id from a right join b on a.dt=b.dt and a.e=b.e order by a.id,b.id
select /*+ merge_join(b@s) */ a.id from a where a.dt in (select /*+ qb_name(s) */ dt from b where b.x>2) order by a.id
select /*+ merge_join(b@s) */ a.id from a where not exists (select /*+ qb_name(s) */ 1 from b where b.x>2 and a.dt=b.dt) order by a.id
select id,row_number() over(partition by dt order by id) r, sum(x) over(partition by dt order by id) s, lag(id) over(partition by dt order by id) l from a order by id
select id,rank() over(partition by dt,e order by x) r from a order by id
select /*+ stream_agg() */ e,count(*),sum(x),max(id) from a group by e order by e
select /*+ stream_agg() */ e,count(distinct y),sum(d) from a group by e,e order by e,2,3
select /*+ merge_join(b@s) */ a.id from a where a.e in (select /*+ qb_name(s) */ e from b where b.x>2) order by a.id
select /*+ merge_join(b@s) */ a.id from a where not exists (select /*+ qb_name(s) */ 1 from b where b.x>2 and a.e=b.e) order by a.id
select id,row_number() over(partition by e order by id) r, sum(x) over(partition by e order by id) s, lag(id) over(partition by e order by id) l from a order by id
select id,rank() over(partition by e,e order by x) r from a order by id
explain format='brief' select /*+ stream_agg() */ y,count(*) from a group by y
explain format='brief' select /*+ merge_join(b) */ a.id,b.id from a join b on a.d=b.d
explain format='brief' select row_number() over(partition by y order by id) r from a
select id,(select /*+ stream_agg() */ count(*) from b where b.x>a.x group by b.e order by b.e limit 1) c from a order by id
select id,(select /*+ merge_join(b1) */ count(*) from b join b b1 on b.d=b1.d and b.x+b1.x>a.x) c from a order by id
select id,(select max(r) from (select row_number() over(partition by b.y order by b.id) r from b where b.x>a.x) z) c from a order by id
