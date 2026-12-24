create table p(id int primary key, a int, c int, key(c))
insert into p values(1,1,1),(2,2,1),(3,3,3),(4,4,null)
create table h(id int primary key, a int, c int) partition by hash(id) partitions 3
insert into h select * from p
with x as (select t.id from p t left join p u on t.c=u.id where t.id=u.id) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id from p t where t.id = (select max(u.id) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id = (select count(u.id) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id = (select sum(u.a) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id from p t where t.id = (select max(u.a) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id from p t where t.a = (select max(u.id) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id from p t where 5 > (select max(u.id) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.id in (select max(u.id) from p u where t.a = u.id)) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id, a from p t where t.id = (select max(u.id) from p u where t.a = u.id) and t.a>0) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with recursive x as (select id from p t where t.id = (select max(u.id) from p u where t.a = u.id) union select id+1 from x where id<5) select * from x
with recursive x as (select 1 as id union all select id+1 from x where id<5 and id = (select max(u.id) from p u where x.id = u.id)) select * from x
with x as (select id from h where id in (1,2)) select * from x y join x z on y.id=z.id
with x as (select id, a from h where id > 1) select * from x y join x z on y.id=z.a where z.id=2 and y.id=2
