create table t(i int, r double, d decimal(10,2), d2 decimal(65,30), s varchar(5))
insert into t values (1,2,3,4,'5'),(10,3,7,11,'3')
create view a as select i/i c1,i/3 c2,d/d c3,d/i c4,i/d c5,d2/d2 c6,r/i c7,s/i c8,i/2.5 c9,d/0.0001 c10,(i/3)*3 c11,sum(i/3) c12,avg(i) c13,i div d c14,i%d c15,d/s c16 from t group by i,d,d2,r,s
-- expect-diff: open audit finding
desc a
select i/i,i/3,d/d,d/i,i/d,d2/d2,i/2.5,(i/3)*3 from t
select i/3 from t union all select 1.23456789
select max(c) from (select i/3 c from t union all select 7) x
create view b as select i/3 c from t union all select 1.23456789
-- expect-diff: open audit finding
desc b
create view c1 as select coalesce(i/3,1) c, if(i,i/3,d) c1, ifnull(i/3,null) c2 from t
-- expect-diff: open audit finding
desc c1
create view c2 as select div_ from (select i/3 as div_ from t) x
-- expect-diff: open audit finding
desc c2
set div_precision_increment=8
select i/3 from t
