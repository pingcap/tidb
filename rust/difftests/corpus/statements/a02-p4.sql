create table p(id int primary key,a int,c int,key(c))
insert into p values (1,1,1),(2,2,1),(3,3,3),(4,4,null)
set tidb_opt_force_inline_cte=0
with x as (select id from p t where t.id = (select sum(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id,(select min(u.id) from p u where t.c = u.id) m from p t) select * from x y join x z on y.id=z.id
with x as (select t.id from p t left join (select u.id i,min(u.id) m from p u group by u.id) u on t.c = u.i where t.id=u.m) select * from x y join x z on y.id=z.id
with x as (select t.id from p t left join (select u.id i,min(u.id) m from p u group by u.id) u on t.c = u.i where t.id=u.m) select * from x y
explain with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select /*+ merge() */ * from x y join x z on y.id=z.id
with x as (select t.id from p t join p u on t.c=u.id where t.id=u.id) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id = (select /*+ no_decorrelate() */ min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id > (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
set tidb_opt_agg_push_down=1
with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
