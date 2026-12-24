create table t1(a int primary key, b int, c varchar(10), d decimal(10,2), key b(b), key cb(c,b))
create table t2(a int, b int not null, c varchar(10) collate utf8mb4_general_ci, d double, key a(a), unique key b(b), key dc(d,c))
create table t3(a bigint unsigned, b int, c char(5), d datetime, primary key(b,c) clustered, key a(a))
create table p1(a int, b int, c varchar(10), d int, key a(a), key b(b)) partition by range(a)(partition p0 values less than (2),partition p1 values less than (4),partition p2 values less than maxvalue)
create table t4(a int, b int, c varchar(10), d int)
insert into t1 values(1,1,'a',1.5),(2,2,'b',2.5),(3,null,'A',null),(4,2,null,2.5),(5,5,'e',-1),(6,3,'1',0)
insert into t2 values(1,1,'A',1.5),(1,2,'b',2.5),(null,3,null,null),(3,4,'e',0),(5,5,'E ',5),(2,6,'1',2.5)
insert into t3 values(1,1,'a','2020-01-01'),(2,1,'b','2020-01-02'),(null,2,'a',null),(18446744073709551615,3,'c','2020-01-01 10:00:00'),(3,5,'1','2021-01-01')
insert into p1 values(1,1,'a',1),(2,2,'b',2),(3,null,'c',3),(4,4,'a',null),(null,5,null,5),(5,1,'b',1)
insert into t4 values(1,1,'a',1),(1,1,'a',1),(2,null,'b',2),(null,null,null,null),(4,3,'c',3),(3,2,'1',1)
-- expect-diff: open audit finding
explain format='plan_tree' select x1.b,x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,max(b) b,1 d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,b,1 d from t1) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,b+1 b,1 d from t1) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,max(b) b,count(*) d from t2 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
-- expect-diff: open audit finding
select x1.b,x3.b from (select a,max(b) b,count(b) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,max(b) b,min(d) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1.5
select x1.b,x3.b from (select a,max(b) b,min(b) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,sum(b) b,min(b) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x3.b from (select a,sum(b) b from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.b=1
select x1.b,x3.b from (select a,c,sum(b) b,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
select x1.b,x1.d from (select a,max(b) b,count(*) d from t1 group by a) x1 where x1.d=1
select x1.b from (select a,max(b) b,count(*) d from t1 group by a) x1 where x1.d=1
-- expect-diff: open audit finding
select x1.b from (select a,max(b) b,count(*) d from t1 group by a having count(*)=1) x1 join t4 x3 on x3.b=x1.a
select x3.b,max(b),count(*) from t1 join t4 x3 using(b) group by a having count(*)>0
select a,max(b) from t1 group by a having count(*)=1
-- expect-diff: open audit finding
select x1.b,x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1, t4 x3 where x3.b=x1.a and x1.d=1
-- expect-diff: open audit finding
select x1.b,x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1 left join t4 x3 on x3.b=x1.a where x1.d=1
-- expect-diff: open audit finding
select x1.b,x3.b from t4 x3 left join (select a,max(b) b,count(*) d from t1 group by a) x1 on x3.b=x1.a and x1.d=1
-- expect-diff: open audit finding
select x1.b,x3.b from t4 x3 left join (select a,max(b) b,count(*) d from t1 group by a having count(*)=1) x1 on x3.b=x1.a
-- expect-diff: open audit finding
select x1.b from (select a,max(b) b,count(*) d from t1 group by a) x1 where x1.d=1 and x1.a in (select b from t4)
select x1.b from (select a,max(b) b,count(*) d from t1 group by a) x1 where x1.d=1 order by x1.a
select x1.b+1 from (select a,max(b) b,count(*) d from t1 group by a) x1 where x1.d=1 group by x1.b
select x4.b from p1 x1 join (select a,max(b) b,count(*) d from t1 group by a) x2 on x2.a=x1.b left join t4 x4 on x4.b=x2.b
select x4.b from p1 x1 join (select a,max(b) b,count(*) d from t1 group by a) x2 on x2.a=x1.b and x1.a>5 left join t4 x4 on x4.b=x2.b
select x4.b from p1 x1 join (select a,max(b) b from t1 group by a) x2 on x2.a=x1.b and x1.a>5 left join t4 x4 on x4.b=x2.b
select x2.b from p1 x1 join (select a,max(b) b from t1 group by a) x2 on x2.a=x1.b join t4 x4 on x4.b=x2.b
-- expect-diff: open audit finding
select x6.b,x1.c from (select a,max(b) b,min(c) c from t1 group by a) x1 left join t3 x3 on x3.a=-1 join t2 x6 on x6.a=x1.b
-- expect-diff: open audit finding
select x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1 left join (select a,max(b) b from t4 group by a) x3 on x3.b=x1.b where x1.d=5
select x3.b from (select a,max(b) b from t1 group by a) x1 left join (select a,max(b) b from t4 group by a) x3 on x3.b=x1.b
select x3.b from (select a,b*2 b from t1) x1 left join (select a,max(b) b from t4 group by a) x3 on x3.b=x1.b
