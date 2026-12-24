set @@session.tidb_mview_enable=1
create table a0(k enum('b','a'), v int)
insert into a0 values('a',1),('b',2)
create materialized view log on a0 (k,v)
-- expect-diff: open audit finding
create materialized view b0 (k,n) refresh fast as select k,count(*) from a0 group by k
