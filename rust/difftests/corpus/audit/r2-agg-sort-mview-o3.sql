create table t (a int, y year, y2 year(4))
insert into t values (1,2000,2001),(2,2001,2001),(3,null,null)
select avg(y), avg(y+0), avg(y2), avg(a) from t
select avg(y) from t group by a
select avg(y) over () from t
select avg(distinct y) from t
select y/3, avg(y)/3, avg(y)*1.0 from t group by y
set div_precision_increment=8
select avg(y), avg(a) from t
create view v5 as select avg(y) c2, avg(y) over () c3 from t
create view v5 as select avg(y) c2 from t
-- expect-diff: open audit finding
desc v5
