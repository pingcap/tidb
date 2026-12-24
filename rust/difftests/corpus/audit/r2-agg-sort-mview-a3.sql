create table d(id int primary key, a decimal(33,15), b decimal(42,15))
insert into d values (1,999999999999999999.9,999999999999999999999999999.9),(2,999999999999999999.9,999999999999999999999999999.9),(3,999999999999999999.9,999999999999999999999999999.9)
select id,a*b from d
select max(a*b) from d
-- expect-diff: open audit finding
select sum(a*b) from d
-- expect-diff: open audit finding
select sum(v) from (select a*b v from d order by id limit 10) x
-- expect-diff: open audit finding
select avg(v) from (select a*b v from d order by id limit 10) x
-- expect-diff: open audit finding
select sum(distinct v) from (select a*b-id*0.000000000000000 v from d order by id limit 10) x
-- expect-diff: open audit finding
select id,sum(a*b) over (order by id) from d
-- expect-diff: open audit finding
select id,avg(a*b) over (order by id rows between 1 preceding and current row) from d
-- expect-diff: open audit finding
select id%2,sum(v) from (select id,a*b v from d order by id limit 10) x group by id%2
