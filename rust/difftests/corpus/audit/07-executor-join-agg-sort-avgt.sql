create table t(x time(3), d datetime, v varchar(10), g int)
insert into t values('-01:00:00','2020-01-01','1.1',1),('10:00:00.5','2020-01-02','2',1),('838:59:59','2020-01-04','3',1)
select concat(avg(x)),concat(avg(d)),concat(avg(v)),concat(sum(x)) from t
select avg(x)*3,avg(d)*3,avg(v)*3 from t
select concat(avg(x) over()),concat(avg(d) over()) from t limit 1
select concat(avg(distinct x)),concat(avg(distinct d)) from t
