create table t(id int primary key,a int,b int,c int,unique key iab(a,b))
insert into t values(1,1,10,0),(2,1,20,0),(3,2,5,0),(4,2,15,0),(5,3,1,0),(6,3,12,0)
select a,b from t where (a,b) in ((1,10),(2,5),(3,1)) order by b limit 1
select a,b from t where a in (1,2) and b in (10,5) order by b limit 1
