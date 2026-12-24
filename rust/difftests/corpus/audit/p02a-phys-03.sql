create table t(a int,b int,c int,d int,key gb(b) global,key gc(c) global) partition by hash(a) partitions 4
insert into t values(1,1,1,0),(2,1,1,0),(3,1,1,0),(4,1,1,0),(7,1,1,0),(8,1,1,0)
select /*+ use_index_merge(t,gb,gc) */ count(*) from t partition(p1) where b=1 and c=1
delete /*+ use_index_merge(t,gb,gc) */ from t partition(p1) where b=1 and c=1
select count(*) from t
