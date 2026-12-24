create table a(id int not null, x int, key(id))
create table b(id int not null, nn int not null, y int, key(id))
create table c(id int not null, nn int not null, z int, key(id))
insert into a values(1,1),(2,2),(3,null),(4,4)
insert into b values(1,1,1),(2,2,null),(3,3,3)
insert into c values(1,1,1),(3,3,null)
select * from a left join (select b.id, c.nn from b left join c on b.id=c.id) x on a.id=x.id where x.nn is null
select * from a left join (b left join c on b.id=c.id) on a.id=b.id where c.nn is null
select * from a left join (b left join c on b.id=c.id) on a.id=b.id where c.id is null
select * from a left join (c right join b on b.id=c.id) on a.id=b.id where c.nn is null
select a.* from a left join (select b.id, max(c.nn) m from b left join c on b.id=c.id group by b.id) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, c.nn m from b left join c on b.id=c.id group by b.id, c.nn) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, c.nn m from b left join c on b.id=c.id order by b.id limit 10) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, c.nn m from b left join c on b.id=c.id union all select id,nn from b where id>5) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, count(*) m from b left join c on b.id=c.id group by b.id) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, (select nn from c where c.id=b.id) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, exists(select nn from c where c.id=b.id) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, b.id in (select nn from c where c.z=b.y) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select b.id, b.y in (select z from c) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select id, nn+1 m from b) x on a.id=x.id where x.m is null
-- expect-diff: open audit finding
select a.* from a left join (select id, nullif(nn,2) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select id, sum(nn) over (partition by id) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select id, lead(nn) over (order by id) m from b) x on a.id=x.id where x.m is null
select a.* from a left join (select id, first_value(nn) over (order by id rows between 1 following and 1 following) m from b) x on a.id=x.id where x.m is null
-- expect-diff: open audit finding
select a.* from a left join (select id, nn from b group by id, nn with rollup) x on a.id=x.id where x.nn is null
-- expect-diff: open audit finding
select a.*, x.* from a left join (select id, nn from b group by id, nn with rollup) x on a.x=x.id where x.nn is null
select a.* from a left join b on a.id=b.id and b.y>1 where b.nn is null
select a.* from a left join b on a.x<=>b.y where b.y is null
select a.* from a left join b on a.x>b.y where b.y is null
select a.* from a left join b on a.x>b.y or a.x=1 where b.y is null
select a.* from a left join b on a.x+b.y=2 where b.y is null
select a.* from a left join b on 1=1 where b.nn is null
select a.*,b.* from b right join a on a.id=b.id where b.nn is null
select a.*,b.* from b right join a on a.id>b.id and b.y is null where b.nn is null
with w as (select b.id, c.nn from b left join c on b.id=c.id) select a.id, w.id, w.nn from a left join w on a.id=w.id where w.nn is null
