set tidb_enable_full_outer_join=on
create table t1(a int primary key, b int, c varchar(10), d decimal(10,2), key b(b), key cb(c,b))
create table t2(a int, b int not null, c varchar(10) collate utf8mb4_general_ci, d double, key a(a), unique key b(b), key dc(d,c))
create table t3(a bigint, b int, c char(5), d datetime, primary key(b,c) clustered, key a(a))
create table p1(a int, b int, c varchar(10), d int, key a(a), key b(b)) partition by range(a)(partition p0 values less than (2),partition p1 values less than (4),partition p2 values less than maxvalue)
create table t4(a int, b int, c varchar(10), d int)
insert into t1 values(1,1,'a',1.5),(2,2,'b',2.5),(3,null,'A',null),(4,2,null,2.5),(5,5,'e',-1),(6,3,'1',0)
insert into t2 values(1,1,'A',1.5),(1,2,'b',2.5),(null,3,null,null),(3,4,'e',0),(5,5,'E ',5),(2,6,'1',2.5)
insert into t3 values(1,1,'a','2020-01-01'),(2,1,'b','2020-01-02'),(null,2,'a',null),(-5,3,'c','2020-01-01 10:00:00'),(3,5,'1','2021-01-01')
insert into p1 values(1,1,'a',1),(2,2,'b',2),(3,null,'c',3),(4,4,'a',null),(null,5,null,5),(5,1,'b',1)
insert into t4 values(1,1,'a',1),(1,1,'a',1),(2,null,'b',2),(null,null,null,null),(4,3,'c',3),(3,2,'1',1)
-- expect-diff: open audit finding
select /*+ hash_join(x2) */ (-1+(greatest(x2.a,x3.a))),x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x1 cross join t2 x2 on x1.d<=-1 join t1 x3 on x1.c=2
-- expect-diff: open audit finding
explain format='brief' select /*+ hash_join(x2) */ (-1+(greatest(x2.a,x3.a))),x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x1 cross join t2 x2 on x1.d<=-1 join t1 x3 on x1.c=2
select /*+ hash_join(x2) */ x2.a,x3.a from t1 x1 cross join t2 x2 on x1.d<=-1 join t1 x3 on x1.c=2
select x2.a,x3.a from t1 x1 cross join t2 x2 on x1.d<=-1 join t1 x3 on x1.c=2
set tidb_enable_full_outer_join=off
-- expect-diff: open audit finding
select /*+ hash_join(x2) */ (-1+(greatest(x2.a,x3.a))),x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x1 cross join t2 x2 on x1.d<=-1 join t1 x3 on x1.c=2
-- expect-diff: open audit finding
select x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x1 join t2 x2 join t1 x3
select x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x1 join t1 x3
select x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b) from t1 x1 join t1 x3
select x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and 1=0) from t1 x1 join t1 x3
select x3.a,(select count(x4.a) from t1 x4 where x4.b=x3.b and x4.d=null) from t1 x3
