set tidb_mview_enable=on
create table b(id int, w int, s varchar(20), d datetime)
insert into b values(1,1,'abc','2020-01-01'),(2,3,'12x',null)
select unix_timestamp(w)>1 from b
insert into b select 3,1,'1',null from b where unix_timestamp(w)>=0 limit 1
create materialized view log on b(id,w,s,d)
create materialized view m1(id,c) refresh fast as select id,count(*) from b where unix_timestamp(w)>1 group by id
-- expect-diff: open audit finding
create materialized view m2(id,c) refresh fast as select id,count(*) from b where s+0>1 group by id
-- expect-diff: open audit finding
create materialized view m3(id,c) refresh fast as select id,count(*) from b where cast(s as signed)>0 group by id
-- expect-diff: open audit finding
create materialized view m4(id,c) refresh fast as select id,count(*) from b where w/0 is null group by id
-- expect-diff: open audit finding
create materialized view m5(id,c) refresh fast as select id,count(*) from b where cast(s as date) is null group by id
-- expect-diff: open audit finding
create materialized view m6(id,c) refresh fast as select id,count(*) from b where cast(s as decimal(1,0)) >0 group by id
-- expect-diff: open audit finding
create materialized view m7(id,c) refresh fast as select id,count(*) from b where year(w)=1 group by id
select * from m2 order by id
select * from m3 order by id
select * from m4 order by id
insert into b values(4,1,'zz',null)
-- expect-diff: open audit finding
refresh materialized view m2 with sync mode fast
-- expect-diff: open audit finding
refresh materialized view m3 with sync mode fast
refresh materialized view m2 fast
refresh materialized view m3 fast
refresh materialized view m2 complete
select * from m2 order by id
select * from m3 order by id
