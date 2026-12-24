create table p(id int primary key, a int, c int, key(c))
insert into p values(1,1,1),(2,2,1),(3,3,3),(4,4,null)
-- expect-diff: open audit finding
explain format='brief' with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
explain format='brief' select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)
select * from (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id) order by id limit 10) y where y.id<10
select * from (select distinct id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) y union all select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)
with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y, p t where y.id=t.id
-- expect-diff: open audit finding
with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id) limit 5) select * from x y join x z on y.id=z.id
with x as (select t.id, min(u.id) m from p t left join p u on t.c=u.id group by t.id) select * from x y join x z on y.id=z.id where y.m=y.id
with x as (select t.id, min(u.id) m from p t left join p u on t.c=u.id group by t.id having m=t.id) select * from x y join x z on y.id=z.id
select t.id, min(u.id) m from p t left join p u on t.c=u.id group by t.id having m=t.id
set tidb_opt_agg_push_down=1
select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)
select t.id, min(u.id) m from p t left join p u on t.c=u.id group by t.id having m=t.id
