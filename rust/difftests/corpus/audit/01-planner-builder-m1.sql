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
select x1.b,x3.b from (select a,max(b) b,min(c) c,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=0
-- expect-diff: open audit finding
select x1.b,x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=1
-- expect-diff: open audit finding
select x1.b,x3.b from (select a,max(b) b,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=5
select x1.b,x3.b from (select a,max(b) b from t1 group by a) x1 join t4 x3 on x3.b=x1.a
select x1.b,x3.b from (select a,max(b) b from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.b=0
select x1.b,x3.b from (select a,max(b) b from t1 group by a) x1 join t4 x3 on x3.b=x1.b
select x3.b from (select a,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a where x1.d=0
select x3.b from (select a,count(*) d from t1 group by a) x1 join t4 x3 on x3.b=x1.a and x1.d='a'
select x1.a,x1.d from (select a,count(*) d from t1 group by a) x1 where x1.d=0
select x1.a,x1.d from (select a,count(*) d from t1 group by a) x1 where x1.d>0
select x1.b from (select a,1 b from t1) x1 where x1.b=0
select x3.a,x1.a from (select a,1 b from t1) x1 join t4 x3 on x3.a=x1.a where x1.b=0
select x3.a,x1.b from (select a,1 b from t1) x1 join t4 x3 on x3.a=x1.a where x1.b=0
select x3.a,x1.k from (select a,1 b,b+1 k from t1) x1 join t4 x3 on x3.a=x1.a where x1.b=0
select x3.a,x1.k from (select a,b+1 k from t1 where 1=0) x1 join t4 x3 on x3.a=x1.a
select x3.a,x1.k from (select a,b+1 k from t1 where 1=0) x1 right join t4 x3 on x3.a=x1.a
select x3.a,x1.k from t4 x3 left join (select a,b+1 k from t1 where 1=0) x1 on x3.a=x1.a
select x3.a,x1.k from t4 x3 left join (select a,b+1 k from t1 where false) x1 on x3.a=x1.k
select x3.a,x1.k from t4 x3, (select a,b+1 k from t1 where 1=0) x1
select x1.b,x3.a,count(*) from (select a,max(b) b from t1 group by a) x1 left join p1 x3 on x1.a!=2 group by x3.a,x1.b
-- expect-diff: open audit finding
select x3.a,count(x1.b) from (select a,max(b) b,count(*) d from t1 group by a) x1 left join p1 x3 on x1.a!=2 where x1.d>0 group by x3.a
select count(x1.b) from (select a,max(b) b,count(*) d from t1 group by a) x1 join p1 x3 on x1.a!=2 where x1.d>0
select x1.b,x1.a from (select a,max(b) b,count(*) d from t1 group by a) x1 join t2 x6 on x6.a=x1.b and x1.b>-1
select x1.c from (select a,max(b) b,min(c) c from t1 group by a) x1 join t2 x6 on x6.a=x1.b
select x1.c from (select a,b+0 b,c from t1) x1 join t2 x6 on x6.a=x1.b
select x1.c,x6.b from (select a,cast(b as signed) b,c from t1) x1 join t2 x6 on x6.a=x1.b join t4 x7 on x7.a=x1.a
select x1.b,(x1.b-x1.a) from (select a,max(b) b from t3 group by a) x1
select x1.b,(x1.b-x1.a) from t3 x1
select b-a from t3
select (b-a) from t3 where b>0
select max(b)-a from t3 group by a
