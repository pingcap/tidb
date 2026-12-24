create table d(id int primary key, g int, a decimal(45,0), b decimal(30,30))
insert into d values (1,1,999999999999999999999999999999999999999999999,0.999999999999999999999999999999),(2,1,999999999999999999999999999999999999999999999,0.999999999999999999999999999999),(3,2,1,0.5)
-- expect-diff: open audit finding
select max(v) from (select a+b v from d order by id limit 10) x
-- expect-diff: open audit finding
select sum(v) from (select a+b v from d order by id limit 10) x
-- expect-diff: open audit finding
select avg(v) from (select a+b v from d order by id limit 10) x
-- expect-diff: open audit finding
select sum(distinct v) from (select a+b*id v from d order by id limit 10) x
-- expect-diff: open audit finding
select max(v) from (select a+b v from d order by id limit 2) x
-- expect-diff: open audit finding
select id, max(a+b) over (order by id) from d
create table m(id int primary key, x decimal(65,1), y decimal(65,30))
insert into m values (1,9999999999999999999999999999999999999999999999999999999999999999.9,99999999999999999999999999999999999.999999999999999999999999999999),(2,9999999999999999999999999999999999999999999999999999999999999999.9,99999999999999999999999999999999999.999999999999999999999999999999)
select sum(x),avg(x) from m
select sum(y),avg(y) from m
select id,sum(x) over (order by id),sum(y) over (order by id) from m
select sum(x*10) from m
-- expect-diff: open audit finding
select sum(x*99999999) from m
-- expect-diff: open audit finding
select sum(v) from (select x*99999999 v from m limit 10) t
select avg(v) from (select x*99999999 v from m limit 10) t
select sum(v) from (select x*y v from m limit 10) t
-- expect-diff: open audit finding
select sum(v) from (select y*99999999999 v from m limit 10) t
-- expect-diff: open audit finding
select sum(v),avg(v),max(v) from (select y*9999999999.5 v from m limit 10) t
