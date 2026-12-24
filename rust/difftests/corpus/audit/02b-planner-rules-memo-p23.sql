create table s(id int primary key, a int, b int, c int, d int, key(a), key(c))
create table w(id int primary key, a int, b int, c decimal(10,2), d int, key(c), key k2(c,d))
insert into s values(1,1,1,1,1),(2,2,2,2,2)
insert into w values(1,1,1,5,1),(2,2,2,1,2)
set tidb_opt_enable_hash_join=0
with x as (select 1, 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y join x z
with x as (select 1, 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y
select 1, 1 as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)
with x as (select id as n from w t where t.c > (select min(u.b) from s u where u.a = t.id)) select y.n from x y join x z on y.n=z.n
with x as (select id as n from w t where t.c > (select u.b from s u where u.id = t.id)) select y.n from x y join x z on y.n=z.n
with x as (select t.id as n from w t left join s u on t.a=u.a) select y.n from x y join x z on y.n=z.n
with x as (select t.id as n from w t left join s u on t.a>u.a) select y.n from x y join x z on y.n=z.n
with x as (select t.id as n from w t left join s u on t.id=u.a where u.b>1) select y.n from x y join x z on y.n=z.n
