create table pq(p decimal(20,10),q decimal(20,10))
insert into pq values(1,3),(2,3),(1,3)
with recursive c as (select p/q x, 1 n from pq union distinct select x,n+1 from c where n<3) select * from c
select p/q,count(*) from pq group by p/q
