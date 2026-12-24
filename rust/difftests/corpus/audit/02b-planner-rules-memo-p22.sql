create table p(id int primary key, a int, c int, key(c))
insert into p values(1,1,1),(2,2,1),(3,3,3),(4,4,null)
-- expect-diff: open audit finding
with x as (select 1 from p t where t.id <=> (select min(u.id) from p u where t.c = u.id)) select * from x y join x z
with x as (select id from p t where t.id <=> (select min(u.id) from p u where t.c = u.id)) select * from x
-- expect-diff: open audit finding
with x as (select id from p t where t.id = (select min(u.id) from p u where t.c = u.id)) select * from x y join x z
with x as (select id from p t where t.id = (select min(u.a) from p u where t.c = u.a)) select * from x y join x z
-- expect-diff: open audit finding
with x as (select id from p t where t.id > (select min(u.id) from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where exists (select 1 from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id from p t where t.a not in (select u.a from p u where t.c = u.id)) select * from x y join x z on y.id=z.id
with x as (select id, (select count(*) from p u where t.c < u.id) n from p t) select * from x y join x z on y.id=z.id
with x as (select id, (select count(*) from p u where t.c = u.id) n from p t) select * from x y join x z on y.id=z.id
with x as (select id, (select u.a from p u where t.c = u.id) n from p t) select * from x y join x z on y.id=z.id
with x as (select id, (select u.a from p u where t.c = u.id limit 1) n from p t) select * from x y join x z on y.id=z.id
-- expect-diff: open audit finding
with x as (select id from p t where t.id <=> (select min(u.id) from p u where t.c = u.id)) select * from x y where id in (select id from x)
set tidb_opt_enable_hash_join=0
with x as (select 1 from p t join p s where t.c <> all (select u.c from p u where u.a = s.id)) select count(*) from x y join x z
with x as (select 1 from p t where t.c > (select min(u.c) from p u where u.a = t.id)) select 1 from x y join x z
select 1 from p t where t.c > (select min(u.c) from p u where u.a = t.id)
with x as (select 1 from p t where t.c > (select min(u.c) from p u where u.a = t.id)) select 1 from x
with x as (select t.id from p t join p s on t.a=s.a) select 1 from x y join x z on y.id=z.id
with x as (select t.id from p t join p s) select count(*) from x y join x z on y.id=z.id
