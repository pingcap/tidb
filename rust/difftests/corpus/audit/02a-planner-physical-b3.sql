create table t(id int primary key, a int, b int, c int, unique key iab(a,b), unique key uc(c))
insert into t values (1,1,10,1),(2,1,20,2),(3,2,5,3),(4,2,15,4),(5,3,1,5),(6,3,12,6),(7,null,3,7),(8,null,13,8)
create table c(a int, b int, c int, primary key(a,b) clustered)
insert into c values (1,10,1),(1,20,2),(2,5,3),(2,15,4),(3,1,5),(3,12,6)
analyze table t, c
select a,b,c from t where (a,b) in ((1,10),(2,5),(3,1)) order by b
explain format='brief' select a,b,c from t where (a,b) in ((1,10),(2,5),(3,1)) order by b
select a,b,c from t where (a,b) in ((1,10),(2,5),(3,1)) order by b limit 1
select a,b,c from t where (a,b) in ((1,10),(2,5),(3,1)) order by b desc limit 1
select a,b,c from c where (a,b) in ((1,10),(2,5),(3,1)) order by b
explain format='brief' select a,b,c from c where (a,b) in ((1,10),(2,5),(3,1)) order by b
select a,b,c from c where (a,b) in ((1,10),(2,5),(3,1)) order by b limit 1
select a,b,c from t where a in (1,2) and b in (10,5) order by b limit 1
explain format='brief' select /*+ order_index(t, uc) */ * from t where c in (1,2)
select /*+ order_index(t, uc) */ * from t where c in (1,2)
show warnings
explain format='brief' select /*+ order_index(t, primary) */ * from t where id=1
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ no_order_index(t, uc) */ * from t where c=1 order by c
explain format='brief' select * from t force index for order by (uc) where c=1
explain format='brief' select _tidb_commit_ts is null, a from t where c=1
select _tidb_commit_ts is null, a from t where c=1
select _tidb_commit_ts is null, a from t where c in (1,2)
select _tidb_commit_ts is null, a from t where id=1
select _tidb_commit_ts is null, a from t where a > 1
select 1 from t where 0.0
explain format='brief' select a from t where 0.0
explain format='brief' select a from t where '0'
explain format='brief' select a from t where 'a'
show warnings
explain format='brief' select a from t where 0e0
explain format='brief' select a from t where 0.1
explain format='brief' select a from t where cast(0 as decimal)
explain format='brief' select a from t where time'00:00:00'
create table l(id int primary key, a int, b int, key(a))
create table r(id int primary key, a int, b int, key(a))
insert into l values(1,1,3),(2,2,2),(3,3,1)
insert into r values(1,1,3),(2,2,2),(3,3,1)
explain format='brief' select /*+ merge_join(l,r) */ l.* from l left join r on l.a=r.a order by l.b
show warnings
explain format='brief' select /*+ merge_join(l,r) */ l.* from l left join r on l.a=r.a order by l.b limit 1
show warnings
create table nh(a int, b int, key(a))
insert into nh values(1,2),(2,1),(3,0)
create table pnh(a int, b int, key(a)) partition by hash(a) partitions 3
insert into pnh values(1,2),(2,1),(3,0),(4,4),(5,5)
